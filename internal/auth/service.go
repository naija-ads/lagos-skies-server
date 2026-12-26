package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/naija-ads/lagos-skies-server/internal/d1"
	"google.golang.org/api/idtoken"
)

const (
	SessionTTL         = 30 * 24 * time.Hour
	RewardCoinBonus    = 4
	DefaultGoogleCID   = "256494304928-e5q7gn7em6369qdj040kgdt8u8bi4isr.apps.googleusercontent.com"
)

var usernameRe = regexp.MustCompile(`^[A-Za-z0-9_]{3,16}$`)

type GoogleIdentity struct {
	Subject       string
	Email         string
	Name          string
	EmailVerified bool
}

type Verifier interface {
	Verify(ctx context.Context, rawToken string) (GoogleIdentity, error)
}

type googleVerifier struct {
	clientID  string
	validator *idtoken.Validator
}

func NewGoogleVerifier(ctx context.Context, clientID string) (Verifier, error) {
	if strings.TrimSpace(clientID) == "" {
		clientID = DefaultGoogleCID
	}
	v, err := idtoken.NewValidator(ctx)
	if err != nil {
		return nil, err
	}
	return googleVerifier{clientID: strings.TrimSpace(clientID), validator: v}, nil
}

func (v googleVerifier) Verify(ctx context.Context, rawToken string) (GoogleIdentity, error) {
	if len(rawToken) == 0 || len(rawToken) > 16384 {
		return GoogleIdentity{}, errors.New("invalid token length")
	}
	payload, err := v.validator.Validate(ctx, rawToken, v.clientID)
	if err != nil {
		return GoogleIdentity{}, err
	}
	if payload.Issuer != "accounts.google.com" && payload.Issuer != "https://accounts.google.com" {
		return GoogleIdentity{}, errors.New("invalid issuer")
	}
	email, _ := payload.Claims["email"].(string)
	name, _ := payload.Claims["name"].(string)
	verified, _ := payload.Claims["email_verified"].(bool)
	if payload.Subject == "" || email == "" || !verified {
		return GoogleIdentity{}, errors.New("unverified google account")
	}
	return GoogleIdentity{
		Subject:       payload.Subject,
		Email:         strings.ToLower(strings.TrimSpace(email)),
		Name:          strings.TrimSpace(name),
		EmailVerified: true,
	}, nil
}

type Handler struct {
	Store    d1.Store
	Verifier Verifier
}

func NewSessionToken() (token string, hashHex string, err error) {
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", "", err
	}
	token = base64.RawURLEncoding.EncodeToString(raw[:])
	return token, HashToken(token), nil
}

func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func ValidUsername(name string) bool {
	return usernameRe.MatchString(strings.TrimSpace(name))
}

// NeedsCustomUsername returns true if the account still holds an auto-generated placeholder name.
func NeedsCustomUsername(name string) bool {
	s := strings.ToLower(strings.TrimSpace(name))
	if !ValidUsername(s) {
		return true
	}
	return strings.HasPrefix(s, "lagospilot") || strings.HasPrefix(s, "pilot_")
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func bearerToken(r *http.Request) string {
	h := r.Header.Get("Authorization")
	if strings.HasPrefix(strings.ToLower(h), "bearer ") {
		return strings.TrimSpace(h[7:])
	}
	return ""
}

func (h *Handler) AuthenticateToken(ctx context.Context, token string) (d1.User, error) {
	if token == "" {
		return d1.User{}, d1.ErrNotFound
	}
	return h.Store.GetUserBySession(ctx, HashToken(token))
}

func (h *Handler) GoogleSignIn(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method_not_allowed"})
		return
	}
	var body struct {
		IDToken            string   `json:"id_token"`
		LocalCoins         int      `json:"local_coins"`
		LocalEarnedCoins   int      `json:"local_earned_coins"`
		LocalOwnedWeapons  []string `json:"local_owned_weapons"`
		DefaultWeaponID    string   `json:"default_weapon_id"`
		LocalOwnedJetpacks []string `json:"local_owned_jetpacks"`
		DefaultJetpackID   string   `json:"default_jetpack_id"`
		PreferredUsername  string   `json:"preferred_username"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32768)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json"})
		return
	}
	id, err := h.Verifier.Verify(r.Context(), body.IDToken)
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid_google_token"})
		return
	}
	preferred := strings.TrimSpace(body.PreferredUsername)
	token, hashHex, err := NewSessionToken()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "session_error"})
		return
	}
	user, err := h.Store.SignInGoogle(r.Context(), id.Subject, id.Email, preferred, body.LocalCoins, body.LocalEarnedCoins, body.LocalOwnedWeapons, strings.TrimSpace(body.DefaultWeaponID), body.LocalOwnedJetpacks, strings.TrimSpace(body.DefaultJetpackID), hashHex, time.Now().Add(SessionTTL))
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"token":               token,
		"user":                user,
		"needs_custom_name":   NeedsCustomUsername(user.Username),
	})
}

func (h *Handler) Me(w http.ResponseWriter, r *http.Request) {
	user, err := h.AuthenticateToken(r.Context(), bearerToken(r))
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"user":              user,
		"needs_custom_name": NeedsCustomUsername(user.Username),
	})
}

func (h *Handler) CheckUsername(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimSpace(r.URL.Query().Get("username"))
	if !ValidUsername(name) {
		writeJSON(w, http.StatusOK, map[string]any{"available": false, "reason": "Use 3-16 letters, numbers, or _"})
		return
	}
	if NeedsCustomUsername(name) {
		writeJSON(w, http.StatusOK, map[string]any{"available": false, "reason": "Choose a personal callsign (not LagosPilot or pilot_)"})
		return
	}
	excludeID := ""
	if tok := bearerToken(r); tok != "" {
		if u, err := h.AuthenticateToken(r.Context(), tok); err == nil {
			excludeID = u.ID
		}
	}
	taken, err := h.Store.IsUsernameTaken(r.Context(), name, excludeID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"available": false, "reason": "Check failed"})
		return
	}
	if taken {
		writeJSON(w, http.StatusOK, map[string]any{"available": false, "reason": "Callsign is already taken"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"available": true, "reason": "Callsign available!"})
}

func (h *Handler) Logout(w http.ResponseWriter, r *http.Request) {
	if tok := bearerToken(r); tok != "" {
		_ = h.Store.DeleteSession(r.Context(), HashToken(tok))
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (h *Handler) UpdateUsername(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method_not_allowed"})
		return
	}
	user, err := h.AuthenticateToken(r.Context(), bearerToken(r))
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	var body struct {
		Username string `json:"username"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json"})
		return
	}
	name := strings.TrimSpace(body.Username)
	if !ValidUsername(name) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Username must be 3-16 characters (letters, numbers, underscore)"})
		return
	}
	if NeedsCustomUsername(name) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Choose a personal callsign (not LagosPilot or pilot_)"})
		return
	}
	taken, tErr := h.Store.IsUsernameTaken(r.Context(), name, user.ID)
	if tErr == nil && taken {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "Username is already taken"})
		return
	}
	updated, err := h.Store.UpdateUsername(r.Context(), user.ID, name)
	if errors.Is(err, d1.ErrUsernameUsed) {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "Username is already taken"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"user": updated})
}

func (h *Handler) BuyWeapon(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method_not_allowed"})
		return
	}
	user, err := h.AuthenticateToken(r.Context(), bearerToken(r))
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	var body struct {
		WeaponID string `json:"weapon_id"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json"})
		return
	}
	updated, err := h.Store.BuyWeapon(r.Context(), user.ID, strings.TrimSpace(body.WeaponID))
	if errors.Is(err, d1.ErrAlreadyOwned) {
		writeJSON(w, http.StatusOK, map[string]any{"user": updated})
		return
	}
	if errors.Is(err, d1.ErrInsufficient) {
		writeJSON(w, http.StatusPaymentRequired, map[string]string{"error": "Not enough coins"})
		return
	}
	if errors.Is(err, d1.ErrInvalidWpn) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Invalid weapon"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"user": updated})
}

func (h *Handler) EquipWeapon(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method_not_allowed"})
		return
	}
	user, err := h.AuthenticateToken(r.Context(), bearerToken(r))
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	var body struct {
		WeaponID string `json:"weapon_id"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json"})
		return
	}
	updated, err := h.Store.EquipWeapon(r.Context(), user.ID, strings.TrimSpace(body.WeaponID))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"user": updated})
}

func (h *Handler) BuyJetpack(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method_not_allowed"})
		return
	}
	user, err := h.AuthenticateToken(r.Context(), bearerToken(r))
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	var body struct {
		JetpackID string `json:"jetpack_id"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json"})
		return
	}
	updated, err := h.Store.BuyJetpack(r.Context(), user.ID, strings.TrimSpace(body.JetpackID))
	if errors.Is(err, d1.ErrAlreadyOwned) {
		writeJSON(w, http.StatusOK, map[string]any{"user": updated})
		return
	}
	if errors.Is(err, d1.ErrInsufficient) {
		writeJSON(w, http.StatusPaymentRequired, map[string]string{"error": "Not enough coins"})
		return
	}
	if errors.Is(err, d1.ErrInvalidWpn) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Invalid jetpack"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"user": updated})
}

func (h *Handler) EquipJetpack(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method_not_allowed"})
		return
	}
	user, err := h.AuthenticateToken(r.Context(), bearerToken(r))
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	var body struct {
		JetpackID string `json:"jetpack_id"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json"})
		return
	}
	updated, err := h.Store.EquipJetpack(r.Context(), user.ID, strings.TrimSpace(body.JetpackID))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"user": updated})
}

func (h *Handler) ClaimReward(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method_not_allowed"})
		return
	}
	user, err := h.AuthenticateToken(r.Context(), bearerToken(r))
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	var body struct {
		ClaimID string `json:"claim_id"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&body); err != nil || strings.TrimSpace(body.ClaimID) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "claim_id required"})
		return
	}
	coins, err := h.Store.ClaimReward(r.Context(), user.ID, strings.TrimSpace(body.ClaimID), RewardCoinBonus)
	if errors.Is(err, d1.ErrDupClaim) {
		writeJSON(w, http.StatusOK, map[string]any{"coins": user.Coins, "duplicate": true})
		return
	}
	if errors.Is(err, d1.ErrRateLimited) {
		writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "Please wait before claiming another reward"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"coins": coins, "bonus": RewardCoinBonus})
}

func (h *Handler) SyncProfile(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method_not_allowed"})
		return
	}
	user, err := h.AuthenticateToken(r.Context(), bearerToken(r))
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	var req d1.SyncProfileRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json"})
		return
	}
	req.DefaultWeaponID = strings.TrimSpace(req.DefaultWeaponID)
	req.DefaultJetpackID = strings.TrimSpace(req.DefaultJetpackID)
	updated, err := h.Store.SyncProfile(r.Context(), user.ID, req)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"user":              updated,
		"needs_custom_name": NeedsCustomUsername(updated.Username),
	})
}

func (h *Handler) ClaimSoloCoins(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method_not_allowed"})
		return
	}
	user, err := h.AuthenticateToken(r.Context(), bearerToken(r))
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	var body struct {
		ClaimID string `json:"claim_id"`
		Coins   int    `json:"coins"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&body); err != nil || strings.TrimSpace(body.ClaimID) == "" || body.Coins <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "claim_id and positive coins required"})
		return
	}
	updated, err := h.Store.ClaimSoloCoins(r.Context(), user.ID, strings.TrimSpace(body.ClaimID), body.Coins)
	if errors.Is(err, d1.ErrDupClaim) {
		writeJSON(w, http.StatusOK, map[string]any{"user": updated, "coins": updated.Coins, "duplicate": true})
		return
	}
	if errors.Is(err, d1.ErrRateLimited) {
		writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "Please wait before syncing again"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"user": updated, "coins": updated.Coins, "credited": body.Coins})
}
