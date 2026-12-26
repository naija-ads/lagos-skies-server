package d1

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/naija-ads/lagos-skies-server/internal/sim"
)

var (
	ErrNotFound     = errors.New("not found")
	ErrUsernameUsed = errors.New("username already taken")
	ErrInsufficient = errors.New("insufficient coins")
	ErrAlreadyOwned = errors.New("weapon already owned")
	ErrInvalidWpn   = errors.New("invalid weapon")
	ErrRateLimited  = errors.New("reward claim too soon")
	ErrDupClaim     = errors.New("reward already claimed")
)

type User struct {
	ID               string   `json:"id"`
	GoogleSub        string   `json:"-"`
	Email            string   `json:"email"`
	Username         string   `json:"username"`
	Coins            int      `json:"coins"`
	OwnedWeapons     []string `json:"owned_weapons"`
	DefaultWeaponID  string   `json:"default_weapon_id"`
	OwnedJetpacks    []string `json:"owned_jetpacks"`
	DefaultJetpackID string   `json:"default_jetpack_id"`
	TotalKills       int      `json:"total_kills"`
	TotalDeaths      int      `json:"total_deaths"`
	MatchesPlayed    int      `json:"matches_played"`
	Wins             int      `json:"wins"`
	CreatedAt        string   `json:"created_at"`
	UpdatedAt        string   `json:"updated_at"`
}

type MatchSummary struct {
	ID             string
	RoomCode       string
	RoomName       string
	Mode           string
	WinnerName     string
	DurationSec    int
	PlayerCount    int
	StartedAt      string
	ReplayKey      string
	ReplayBytes    int
	PlayersJSON    string
	HighlightsJSON string
	Players        []PlayerMatchStat
}

type MatchRecord struct {
	ID             string          `json:"id"`
	RoomCode       string          `json:"room_code"`
	RoomName       string          `json:"room_name"`
	Mode           string          `json:"mode"`
	WinnerName     string          `json:"winner_name"`
	DurationSec    int             `json:"duration_sec"`
	PlayerCount    int             `json:"player_count"`
	StartedAt      string          `json:"started_at"`
	EndedAt        string          `json:"ended_at"`
	ReplayKey      string          `json:"replay_key"`
	ReplayBytes    int             `json:"replay_bytes"`
	HasReplay      bool            `json:"has_replay"`
	VoiceClipCount int             `json:"voice_clip_count"`
	Players        json.RawMessage `json:"players"`
	Highlights     json.RawMessage `json:"highlights"`
}

type VoiceClipRecord struct {
	ID         string `json:"id"`
	MatchID    string `json:"match_id"`
	UserID     string `json:"user_id"`
	Username   string `json:"username"`
	Slot       int    `json:"slot"`
	Team       int    `json:"team"`
	Channel    string `json:"channel"`
	StartMs    int    `json:"start_ms"`
	DurationMs int    `json:"duration_ms"`
	MimeType   string `json:"mime_type"`
	StorageKey string `json:"storage_key"`
	SizeBytes  int    `json:"size_bytes"`
	CreatedAt  string `json:"created_at"`
}

type PlayerMatchStat struct {
	UserID string
	Kills  int
	Deaths int
	Won    bool
}

type SyncProfileRequest struct {
	LocalCoins         int      `json:"local_coins"`
	LocalOwnedWeapons  []string `json:"local_owned_weapons"`
	DefaultWeaponID    string   `json:"default_weapon_id"`
	LocalOwnedJetpacks []string `json:"local_owned_jetpacks"`
	DefaultJetpackID   string   `json:"default_jetpack_id"`
	LegacyMerge        bool     `json:"legacy_merge"`
}

type Store interface {
	SignInGoogle(ctx context.Context, sub, email, preferredName string, localCoins, localEarnedCoins int, localOwned []string, localDefaultWpn string, localOwnedJetpacks []string, localDefaultJetpack, tokenHash string, expiresAt time.Time) (User, error)
	GetUserBySession(ctx context.Context, tokenHash string) (User, error)
	DeleteSession(ctx context.Context, tokenHash string) error
	IsUsernameTaken(ctx context.Context, username, excludeUserID string) (bool, error)
	UpdateUsername(ctx context.Context, userID, username string) (User, error)
	SyncProfile(ctx context.Context, userID string, req SyncProfileRequest) (User, error)
	BuyWeapon(ctx context.Context, userID, weaponID string) (User, error)
	EquipWeapon(ctx context.Context, userID, weaponID string) (User, error)
	BuyJetpack(ctx context.Context, userID, jetpackID string) (User, error)
	EquipJetpack(ctx context.Context, userID, jetpackID string) (User, error)
	ClaimReward(ctx context.Context, userID, claimID string, amount int) (int, error)
	ClaimSoloCoins(ctx context.Context, userID, claimID string, amount int) (User, error)
	RecordMatch(ctx context.Context, summary MatchSummary) error
	AddOnlineLeaveStats(ctx context.Context, userID string, kills, deaths int) error
	SaveVoiceClips(ctx context.Context, matchID string, clips []VoiceClipRecord) error
	ListMatches(ctx context.Context, limit int) ([]MatchRecord, error)
	GetMatch(ctx context.Context, matchID string) (MatchRecord, []VoiceClipRecord, error)
}

// --- Cloudflare D1 REST Client ---

type Client struct {
	endpoint string
	token    string
	http     *http.Client
}

type d1Stmt struct {
	SQL    string   `json:"sql"`
	Params []string `json:"params,omitempty"`
}

type d1Envelope struct {
	Success bool `json:"success"`
	Errors  []struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"errors"`
	Result []struct {
		Success bool `json:"success"`
		Meta    struct {
			Changes int64 `json:"changes"`
		} `json:"meta"`
		Results struct {
			Columns []string `json:"columns"`
			Rows    [][]any  `json:"rows"`
		} `json:"results"`
	} `json:"result"`
}

func NewD1Store(accountID, databaseID, token string) (*Client, error) {
	if strings.TrimSpace(accountID) == "" || strings.TrimSpace(databaseID) == "" || strings.TrimSpace(token) == "" {
		return nil, errors.New("D1_ACCOUNT_ID, D1_DATABASE_ID, D1_API_TOKEN required")
	}
	endpoint := "https://api.cloudflare.com/client/v4/accounts/" + url.PathEscape(strings.TrimSpace(accountID)) +
		"/d1/database/" + url.PathEscape(strings.TrimSpace(databaseID)) + "/raw"
	c := &Client{
		endpoint: endpoint,
		token:    strings.TrimSpace(token),
		http:     &http.Client{Timeout: 10 * time.Second},
	}
	c.ensureJetpackColumns()
	c.ensureReplaySchema()
	return c, nil
}

func (c *Client) ensureJetpackColumns() {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	_, _, _ = c.query(ctx, `ALTER TABLE users ADD COLUMN owned_jetpacks TEXT NOT NULL DEFAULT '["starter"]'`)
	_, _, _ = c.query(ctx, `ALTER TABLE users ADD COLUMN default_jetpack_id TEXT NOT NULL DEFAULT 'starter'`)
}

func (c *Client) ensureReplaySchema() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, _, _ = c.query(ctx, `ALTER TABLE match_history ADD COLUMN room_name TEXT NOT NULL DEFAULT ''`)
	_, _, _ = c.query(ctx, `ALTER TABLE match_history ADD COLUMN started_at TEXT NOT NULL DEFAULT ''`)
	_, _, _ = c.query(ctx, `ALTER TABLE match_history ADD COLUMN replay_key TEXT NOT NULL DEFAULT ''`)
	_, _, _ = c.query(ctx, `ALTER TABLE match_history ADD COLUMN replay_bytes INTEGER NOT NULL DEFAULT 0`)
	_, _, _ = c.query(ctx, `ALTER TABLE match_history ADD COLUMN players_json TEXT NOT NULL DEFAULT '[]'`)
	_, _, _ = c.query(ctx, `ALTER TABLE match_history ADD COLUMN highlights_json TEXT NOT NULL DEFAULT '[]'`)
	_, _, _ = c.query(ctx, `ALTER TABLE match_history ADD COLUMN voice_clip_count INTEGER NOT NULL DEFAULT 0`)
	_, _, _ = c.query(ctx, `CREATE TABLE IF NOT EXISTS match_voice_clips (
		id TEXT PRIMARY KEY,
		match_id TEXT NOT NULL,
		user_id TEXT NOT NULL,
		username TEXT NOT NULL,
		slot INTEGER NOT NULL,
		team INTEGER NOT NULL DEFAULT 0,
		channel TEXT NOT NULL DEFAULT 'all',
		start_ms INTEGER NOT NULL,
		duration_ms INTEGER NOT NULL,
		mime_type TEXT NOT NULL,
		storage_key TEXT NOT NULL,
		size_bytes INTEGER NOT NULL,
		created_at TEXT NOT NULL
	)`)
}

func (c *Client) query(ctx context.Context, sql string, params ...string) ([][]any, int64, error) {
	body, err := json.Marshal(d1Stmt{SQL: sql, Params: params})
	if err != nil {
		return nil, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, 0, err
	}
	var env d1Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, 0, fmt.Errorf("d1 decode: %w", err)
	}
	if resp.StatusCode >= 400 || !env.Success || len(env.Result) == 0 {
		if len(env.Errors) > 0 {
			return nil, 0, fmt.Errorf("d1 error %d: %s", env.Errors[0].Code, env.Errors[0].Message)
		}
		return nil, 0, fmt.Errorf("d1 status %d", resp.StatusCode)
	}
	return env.Result[0].Results.Rows, env.Result[0].Meta.Changes, nil
}

func asStr(v any) string {
	if v == nil {
		return ""
	}
	return fmt.Sprint(v)
}

func asInt(v any) int {
	switch x := v.(type) {
	case float64:
		return int(x)
	case int:
		return x
	case int64:
		return int(x)
	case string:
		var n int
		fmt.Sscanf(x, "%d", &n)
		return n
	default:
		return 0
	}
}

func scanUser(row []any) User {
	u := User{
		ID:              asStr(row[0]),
		GoogleSub:       asStr(row[1]),
		Email:           asStr(row[2]),
		Username:        asStr(row[3]),
		Coins:           asInt(row[4]),
		DefaultWeaponID: asStr(row[6]),
		TotalKills:      asInt(row[7]),
		TotalDeaths:     asInt(row[8]),
		MatchesPlayed:   asInt(row[9]),
		Wins:            asInt(row[10]),
		CreatedAt:       asStr(row[11]),
		UpdatedAt:       asStr(row[12]),
	}
	_ = json.Unmarshal([]byte(asStr(row[5])), &u.OwnedWeapons)
	u.OwnedWeapons = sanitizeOwned(u.OwnedWeapons)
	if u.DefaultWeaponID == "" || !contains(u.OwnedWeapons, u.DefaultWeaponID) {
		u.DefaultWeaponID = "smg"
	}
	if len(row) >= 15 {
		_ = json.Unmarshal([]byte(asStr(row[13])), &u.OwnedJetpacks)
		u.DefaultJetpackID = asStr(row[14])
	}
	u.OwnedJetpacks = sanitizeOwnedJetpacks(u.OwnedJetpacks)
	if u.DefaultJetpackID == "" || !contains(u.OwnedJetpacks, u.DefaultJetpackID) {
		u.DefaultJetpackID = "starter"
	}
	return u
}

func sanitizeOwned(in []string) []string {
	seen := map[string]bool{"smg": true}
	out := []string{"smg"}
	for _, wid := range in {
		if sim.WeaponIndexByID(wid) >= 0 && !seen[wid] {
			seen[wid] = true
			out = append(out, wid)
		}
	}
	return out
}

func sanitizeOwnedJetpacks(in []string) []string {
	seen := map[string]bool{"starter": true}
	out := []string{"starter"}
	for _, jid := range in {
		if sim.JetpackIndexByID(jid) >= 0 && !seen[jid] {
			seen[jid] = true
			out = append(out, jid)
		}
	}
	return out
}

func mergeOwnedJetpacks(existing, incoming []string) ([]string, bool) {
	base := sanitizeOwnedJetpacks(existing)
	seen := make(map[string]bool, len(base))
	for _, j := range base {
		seen[j] = true
	}
	changed := false
	for _, jid := range incoming {
		if sim.JetpackIndexByID(jid) >= 0 && !seen[jid] {
			seen[jid] = true
			base = append(base, jid)
			changed = true
		}
	}
	return base, changed
}

func contains(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

func sanitizeUsername(raw, fallback string) string {
	var b strings.Builder
	for _, r := range raw {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' {
			b.WriteRune(r)
		}
		if b.Len() >= 14 {
			break
		}
	}
	out := b.String()
	if len(out) < 3 {
		out = fallback
	}
	if len(out) > 16 {
		out = out[:16]
	}
	return out
}

func mergeOwned(existing, incoming []string) ([]string, bool) {
	base := sanitizeOwned(existing)
	seen := make(map[string]bool, len(base))
	for _, w := range base {
		seen[w] = true
	}
	changed := false
	for _, wid := range incoming {
		if sim.WeaponIndexByID(wid) >= 0 && !seen[wid] {
			seen[wid] = true
			base = append(base, wid)
			changed = true
		}
	}
	return base, changed
}

const userCols = `id, google_sub, email, username, coins, owned_weapons, default_weapon_id, total_kills, total_deaths, matches_played, wins, created_at, updated_at, owned_jetpacks, default_jetpack_id`

func (c *Client) SignInGoogle(ctx context.Context, sub, email, preferredName string, localCoins, localEarnedCoins int, localOwned []string, localDefaultWpn string, localOwnedJetpacks []string, localDefaultJetpack, tokenHash string, expiresAt time.Time) (User, error) {
	now := time.Now().UTC().Format(time.RFC3339)
	rows, _, err := c.query(ctx, `SELECT `+userCols+` FROM users WHERE google_sub = ? LIMIT 1`, sub)
	if err != nil {
		return User{}, err
	}
	var u User
	if len(rows) > 0 {
		u = scanUser(rows[0])
		mergedOwned, ownedChanged := mergeOwned(u.OwnedWeapons, localOwned)
		mergedJets, jetsChanged := mergeOwnedJetpacks(u.OwnedJetpacks, localOwnedJetpacks)
		earnedAdd := localEarnedCoins
		if earnedAdd < 0 {
			earnedAdd = 0
		}
		if earnedAdd > 300 {
			earnedAdd = 300
		}
		if ownedChanged || jetsChanged || earnedAdd > 0 {
			u.OwnedWeapons = mergedOwned
			u.OwnedJetpacks = mergedJets
			u.Coins += earnedAdd
			if u.DefaultWeaponID == "smg" && localDefaultWpn != "" && contains(u.OwnedWeapons, localDefaultWpn) {
				u.DefaultWeaponID = localDefaultWpn
			}
			if u.DefaultJetpackID == "starter" && localDefaultJetpack != "" && contains(u.OwnedJetpacks, localDefaultJetpack) {
				u.DefaultJetpackID = localDefaultJetpack
			}
			u.UpdatedAt = now
			ownedJSON, _ := json.Marshal(u.OwnedWeapons)
			jetsJSON, _ := json.Marshal(u.OwnedJetpacks)
			_, _, uErr := c.query(ctx,
				`UPDATE users SET coins = ?, owned_weapons = ?, default_weapon_id = ?, owned_jetpacks = ?, default_jetpack_id = ?, updated_at = ? WHERE id = ?`,
				fmt.Sprint(u.Coins), string(ownedJSON), u.DefaultWeaponID, string(jetsJSON), u.DefaultJetpackID, now, u.ID)
			if uErr != nil {
				return User{}, uErr
			}
		}
	} else {
		coins := localCoins
		if coins < 10 {
			coins = 10
		}
		if coins > 500 {
			coins = 500
		}
		owned := sanitizeOwned(localOwned)
		defWpn := "smg"
		if localDefaultWpn != "" && contains(owned, localDefaultWpn) {
			defWpn = localDefaultWpn
		}
		ownedJets := sanitizeOwnedJetpacks(localOwnedJetpacks)
		defJet := "starter"
		if localDefaultJetpack != "" && contains(ownedJets, localDefaultJetpack) {
			defJet = localDefaultJetpack
		}
		ownedJSON, _ := json.Marshal(owned)
		jetsJSON, _ := json.Marshal(ownedJets)
		cleanPref := strings.ToLower(strings.TrimSpace(preferredName))
		base := sanitizeUsername(preferredName, "")
		if base == "" || strings.HasPrefix(cleanPref, "lagospilot") || strings.HasPrefix(cleanPref, "pilot_") {
			base = "pilot_" + strings.ReplaceAll(uuid.NewString()[:6], "-", "")
		}
		u = User{
			ID:               uuid.NewString(),
			GoogleSub:        sub,
			Email:            email,
			Username:         base,
			Coins:            coins,
			OwnedWeapons:     owned,
			DefaultWeaponID:  defWpn,
			OwnedJetpacks:    ownedJets,
			DefaultJetpackID: defJet,
			CreatedAt:        now,
			UpdatedAt:        now,
		}
		// Retry username with random suffix on uniqueness collision
		var inserted bool
		for attempt := 0; attempt < 5; attempt++ {
			cand := base
			if attempt > 0 {
				suffix := uuid.NewString()[:3]
				if len(cand) > 12 {
					cand = cand[:12]
				}
				cand = cand + "_" + suffix
			}
			_, _, iErr := c.query(ctx,
				`INSERT INTO users (`+userCols+`) VALUES (?, ?, ?, ?, ?, ?, ?, 0, 0, 0, 0, ?, ?, ?, ?)`,
				u.ID, sub, email, cand, fmt.Sprint(coins), string(ownedJSON), defWpn, now, now, string(jetsJSON), defJet)
			if iErr == nil {
				u.Username = cand
				inserted = true
				break
			}
			if !strings.Contains(strings.ToLower(iErr.Error()), "unique") {
				return User{}, iErr
			}
		}
		if !inserted {
			return User{}, ErrUsernameUsed
		}
	}

	_, _, err = c.query(ctx,
		`INSERT INTO sessions (token_hash, user_id, expires_at, created_at) VALUES (?, ?, ?, ?)`,
		tokenHash, u.ID, expiresAt.UTC().Format(time.RFC3339), now)
	if err != nil {
		return User{}, err
	}
	return u, nil
}

func (c *Client) SyncProfile(ctx context.Context, userID string, req SyncProfileRequest) (User, error) {
	rows, _, err := c.query(ctx, `SELECT `+userCols+` FROM users WHERE id = ? LIMIT 1`, userID)
	if err != nil || len(rows) == 0 {
		return User{}, ErrNotFound
	}
	u := scanUser(rows[0])
	if !req.LegacyMerge {
		return u, nil
	}
	mergedOwned, changed := mergeOwned(u.OwnedWeapons, req.LocalOwnedWeapons)
	if changed {
		u.OwnedWeapons = mergedOwned
	}
	mergedJets, jetsChanged := mergeOwnedJetpacks(u.OwnedJetpacks, req.LocalOwnedJetpacks)
	if jetsChanged {
		u.OwnedJetpacks = mergedJets
		changed = true
	}
	localCoins := req.LocalCoins
	if localCoins > 500 {
		localCoins = 500
	}
	if localCoins > u.Coins {
		u.Coins = localCoins
		changed = true
	}
	if u.DefaultWeaponID == "smg" && req.DefaultWeaponID != "" && req.DefaultWeaponID != "smg" && contains(u.OwnedWeapons, req.DefaultWeaponID) {
		u.DefaultWeaponID = req.DefaultWeaponID
		changed = true
	}
	if u.DefaultJetpackID == "starter" && req.DefaultJetpackID != "" && req.DefaultJetpackID != "starter" && contains(u.OwnedJetpacks, req.DefaultJetpackID) {
		u.DefaultJetpackID = req.DefaultJetpackID
		changed = true
	}
	if !changed {
		return u, nil
	}
	now := time.Now().UTC().Format(time.RFC3339)
	ownedJSON, _ := json.Marshal(u.OwnedWeapons)
	jetsJSON, _ := json.Marshal(u.OwnedJetpacks)
	_, _, err = c.query(ctx,
		`UPDATE users SET coins = ?, owned_weapons = ?, default_weapon_id = ?, owned_jetpacks = ?, default_jetpack_id = ?, updated_at = ? WHERE id = ?`,
		fmt.Sprint(u.Coins), string(ownedJSON), u.DefaultWeaponID, string(jetsJSON), u.DefaultJetpackID, now, userID)
	if err != nil {
		return User{}, err
	}
	u.UpdatedAt = now
	return u, nil
}

func (c *Client) GetUserBySession(ctx context.Context, tokenHash string) (User, error) {
	now := time.Now().UTC().Format(time.RFC3339)
	rows, _, err := c.query(ctx,
		`SELECT u.id, u.google_sub, u.email, u.username, u.coins, u.owned_weapons, u.default_weapon_id, u.total_kills, u.total_deaths, u.matches_played, u.wins, u.created_at, u.updated_at, u.owned_jetpacks, u.default_jetpack_id
		 FROM sessions s JOIN users u ON u.id = s.user_id
		 WHERE s.token_hash = ? AND s.expires_at > ? LIMIT 1`,
		tokenHash, now)
	if err != nil {
		return User{}, err
	}
	if len(rows) == 0 {
		return User{}, ErrNotFound
	}
	return scanUser(rows[0]), nil
}

func (c *Client) DeleteSession(ctx context.Context, tokenHash string) error {
	_, _, err := c.query(ctx, `DELETE FROM sessions WHERE token_hash = ?`, tokenHash)
	return err
}

func (c *Client) IsUsernameTaken(ctx context.Context, username, excludeUserID string) (bool, error) {
	rows, _, err := c.query(ctx, `SELECT id FROM users WHERE LOWER(username) = LOWER(?) AND id != ? LIMIT 1`, username, excludeUserID)
	if err != nil {
		return false, err
	}
	return len(rows) > 0, nil
}

func (c *Client) UpdateUsername(ctx context.Context, userID, username string) (User, error) {
	now := time.Now().UTC().Format(time.RFC3339)
	_, ch, err := c.query(ctx, `UPDATE users SET username = ?, updated_at = ? WHERE id = ?`, username, now, userID)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return User{}, ErrUsernameUsed
		}
		return User{}, err
	}
	if ch == 0 {
		return User{}, ErrNotFound
	}
	rows, _, err := c.query(ctx, `SELECT `+userCols+` FROM users WHERE id = ? LIMIT 1`, userID)
	if err != nil || len(rows) == 0 {
		return User{}, ErrNotFound
	}
	return scanUser(rows[0]), nil
}

func (c *Client) BuyWeapon(ctx context.Context, userID, weaponID string) (User, error) {
	wIdx := sim.WeaponIndexByID(weaponID)
	if wIdx < 0 {
		return User{}, ErrInvalidWpn
	}
	price := sim.Weapons[wIdx].Price
	rows, _, err := c.query(ctx, `SELECT `+userCols+` FROM users WHERE id = ? LIMIT 1`, userID)
	if err != nil || len(rows) == 0 {
		return User{}, ErrNotFound
	}
	u := scanUser(rows[0])
	if contains(u.OwnedWeapons, weaponID) {
		return u, ErrAlreadyOwned
	}
	if u.Coins < price {
		return User{}, ErrInsufficient
	}
	nextOwned := append(u.OwnedWeapons, weaponID)
	ownedJSON, _ := json.Marshal(nextOwned)
	now := time.Now().UTC().Format(time.RFC3339)
	_, ch, err := c.query(ctx,
		`UPDATE users SET coins = coins - ?, owned_weapons = ?, updated_at = ? WHERE id = ? AND coins >= ?`,
		fmt.Sprint(price), string(ownedJSON), now, userID, fmt.Sprint(price))
	if err != nil {
		return User{}, err
	}
	if ch == 0 {
		return User{}, ErrInsufficient
	}
	u.Coins -= price
	u.OwnedWeapons = nextOwned
	u.UpdatedAt = now
	return u, nil
}

func (c *Client) EquipWeapon(ctx context.Context, userID, weaponID string) (User, error) {
	rows, _, err := c.query(ctx, `SELECT `+userCols+` FROM users WHERE id = ? LIMIT 1`, userID)
	if err != nil || len(rows) == 0 {
		return User{}, ErrNotFound
	}
	u := scanUser(rows[0])
	if !contains(u.OwnedWeapons, weaponID) {
		return User{}, ErrInvalidWpn
	}
	now := time.Now().UTC().Format(time.RFC3339)
	_, _, err = c.query(ctx, `UPDATE users SET default_weapon_id = ?, updated_at = ? WHERE id = ?`, weaponID, now, userID)
	if err != nil {
		return User{}, err
	}
	u.DefaultWeaponID = weaponID
	u.UpdatedAt = now
	return u, nil
}

func (c *Client) BuyJetpack(ctx context.Context, userID, jetpackID string) (User, error) {
	jIdx := sim.JetpackIndexByID(jetpackID)
	if jIdx < 0 {
		return User{}, ErrInvalidWpn
	}
	price := sim.Jetpacks[jIdx].Price
	rows, _, err := c.query(ctx, `SELECT `+userCols+` FROM users WHERE id = ? LIMIT 1`, userID)
	if err != nil || len(rows) == 0 {
		return User{}, ErrNotFound
	}
	u := scanUser(rows[0])
	if contains(u.OwnedJetpacks, jetpackID) {
		return u, ErrAlreadyOwned
	}
	if u.Coins < price {
		return User{}, ErrInsufficient
	}
	nextOwned := append(u.OwnedJetpacks, jetpackID)
	jetsJSON, _ := json.Marshal(nextOwned)
	now := time.Now().UTC().Format(time.RFC3339)
	_, ch, err := c.query(ctx,
		`UPDATE users SET coins = coins - ?, owned_jetpacks = ?, updated_at = ? WHERE id = ? AND coins >= ?`,
		fmt.Sprint(price), string(jetsJSON), now, userID, fmt.Sprint(price))
	if err != nil {
		return User{}, err
	}
	if ch == 0 {
		return User{}, ErrInsufficient
	}
	u.Coins -= price
	u.OwnedJetpacks = nextOwned
	u.UpdatedAt = now
	return u, nil
}

func (c *Client) EquipJetpack(ctx context.Context, userID, jetpackID string) (User, error) {
	rows, _, err := c.query(ctx, `SELECT `+userCols+` FROM users WHERE id = ? LIMIT 1`, userID)
	if err != nil || len(rows) == 0 {
		return User{}, ErrNotFound
	}
	u := scanUser(rows[0])
	if !contains(u.OwnedJetpacks, jetpackID) {
		return User{}, ErrInvalidWpn
	}
	now := time.Now().UTC().Format(time.RFC3339)
	_, _, err = c.query(ctx, `UPDATE users SET default_jetpack_id = ?, updated_at = ? WHERE id = ?`, jetpackID, now, userID)
	if err != nil {
		return User{}, err
	}
	u.DefaultJetpackID = jetpackID
	u.UpdatedAt = now
	return u, nil
}

func (c *Client) ClaimReward(ctx context.Context, userID, claimID string, amount int) (int, error) {
	now := time.Now().UTC()
	cutoff := now.Add(-12 * time.Second).Format(time.RFC3339)
	rows, _, err := c.query(ctx, `SELECT created_at FROM reward_claims WHERE user_id = ? AND claim_id NOT LIKE 'solo_%' AND created_at > ? LIMIT 1`, userID, cutoff)
	if err != nil {
		return 0, err
	}
	if len(rows) > 0 {
		return 0, ErrRateLimited
	}
	nowStr := now.Format(time.RFC3339)
	_, _, err = c.query(ctx,
		`INSERT INTO reward_claims (claim_id, user_id, coins, created_at) VALUES (?, ?, ?, ?)`,
		claimID, userID, fmt.Sprint(amount), nowStr)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return 0, ErrDupClaim
		}
		return 0, err
	}
	_, _, err = c.query(ctx, `UPDATE users SET coins = coins + ?, updated_at = ? WHERE id = ?`, fmt.Sprint(amount), nowStr, userID)
	if err != nil {
		return 0, err
	}
	cRows, _, err := c.query(ctx, `SELECT coins FROM users WHERE id = ? LIMIT 1`, userID)
	if err != nil || len(cRows) == 0 {
		return 0, err
	}
	return asInt(cRows[0][0]), nil
}

func (c *Client) ClaimSoloCoins(ctx context.Context, userID, claimID string, amount int) (User, error) {
	if !strings.HasPrefix(claimID, "solo_") {
		claimID = "solo_" + claimID
	}
	if amount < 1 {
		return User{}, errors.New("amount must be positive")
	}
	if amount > 60 {
		amount = 60
	}
	now := time.Now().UTC()
	cutoff := now.Add(-3 * time.Second).Format(time.RFC3339)
	rows, _, err := c.query(ctx, `SELECT created_at FROM reward_claims WHERE user_id = ? AND claim_id LIKE 'solo_%' AND created_at > ? LIMIT 1`, userID, cutoff)
	if err != nil {
		return User{}, err
	}
	if len(rows) > 0 {
		return User{}, ErrRateLimited
	}
	nowStr := now.Format(time.RFC3339)
	_, _, err = c.query(ctx,
		`INSERT INTO reward_claims (claim_id, user_id, coins, created_at) VALUES (?, ?, ?, ?)`,
		claimID, userID, fmt.Sprint(amount), nowStr)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			uRows, _, _ := c.query(ctx, `SELECT `+userCols+` FROM users WHERE id = ? LIMIT 1`, userID)
			if len(uRows) > 0 {
				return scanUser(uRows[0]), ErrDupClaim
			}
			return User{}, ErrDupClaim
		}
		return User{}, err
	}
	_, _, err = c.query(ctx, `UPDATE users SET coins = coins + ?, updated_at = ? WHERE id = ?`, fmt.Sprint(amount), nowStr, userID)
	if err != nil {
		return User{}, err
	}
	uRows, _, err := c.query(ctx, `SELECT `+userCols+` FROM users WHERE id = ? LIMIT 1`, userID)
	if err != nil || len(uRows) == 0 {
		return User{}, ErrNotFound
	}
	return scanUser(uRows[0]), nil
}

func (c *Client) AddOnlineLeaveStats(ctx context.Context, userID string, kills, deaths int) error {
	if userID == "" || (kills <= 0 && deaths <= 0) {
		return nil
	}
	if kills < 0 {
		kills = 0
	}
	if deaths < 0 {
		deaths = 0
	}
	now := time.Now().UTC().Format(time.RFC3339)
	_, _, err := c.query(ctx,
		`UPDATE users SET coins = coins + ?, total_kills = total_kills + ?, total_deaths = total_deaths + ?, updated_at = ? WHERE id = ?`,
		fmt.Sprint(kills), fmt.Sprint(kills), fmt.Sprint(deaths), now, userID)
	return err
}

func (c *Client) RecordMatch(ctx context.Context, summary MatchSummary) error {
	now := time.Now().UTC().Format(time.RFC3339)
	matchID := strings.TrimSpace(summary.ID)
	if matchID == "" {
		matchID = uuid.NewString()
	}
	playersJSON := strings.TrimSpace(summary.PlayersJSON)
	if playersJSON == "" {
		playersJSON = "[]"
	}
	highlightsJSON := strings.TrimSpace(summary.HighlightsJSON)
	if highlightsJSON == "" {
		highlightsJSON = "[]"
	}
	_, _, err := c.query(ctx,
		`INSERT INTO match_history (id, room_code, room_name, mode, winner_name, duration_sec, player_count, started_at, ended_at, replay_key, replay_bytes, players_json, highlights_json, voice_clip_count)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)`,
		matchID, summary.RoomCode, summary.RoomName, summary.Mode, summary.WinnerName,
		fmt.Sprint(summary.DurationSec), fmt.Sprint(summary.PlayerCount), summary.StartedAt, now,
		summary.ReplayKey, fmt.Sprint(summary.ReplayBytes), playersJSON, highlightsJSON)
	if err != nil {
		return err
	}
	for _, p := range summary.Players {
		if p.UserID == "" {
			continue
		}
		winInc := 0
		if p.Won {
			winInc = 1
		}
		_, _, _ = c.query(ctx,
			`UPDATE users SET coins = coins + ?, total_kills = total_kills + ?, total_deaths = total_deaths + ?, matches_played = matches_played + 1, wins = wins + ?, updated_at = ? WHERE id = ?`,
			fmt.Sprint(p.Kills), fmt.Sprint(p.Kills), fmt.Sprint(p.Deaths), fmt.Sprint(winInc), now, p.UserID)
	}
	return nil
}

func safeJSONRaw(s string) json.RawMessage {
	s = strings.TrimSpace(s)
	if s == "" || !json.Valid([]byte(s)) {
		return json.RawMessage("[]")
	}
	return json.RawMessage(s)
}

func scanMatchRecord(row []any) MatchRecord {
	rk := asStr(row[9])
	return MatchRecord{
		ID:             asStr(row[0]),
		RoomCode:       asStr(row[1]),
		RoomName:       asStr(row[2]),
		Mode:           asStr(row[3]),
		WinnerName:     asStr(row[4]),
		DurationSec:    asInt(row[5]),
		PlayerCount:    asInt(row[6]),
		StartedAt:      asStr(row[7]),
		EndedAt:        asStr(row[8]),
		ReplayKey:      rk,
		ReplayBytes:    asInt(row[10]),
		HasReplay:      rk != "",
		Players:        safeJSONRaw(asStr(row[11])),
		Highlights:     safeJSONRaw(asStr(row[12])),
		VoiceClipCount: asInt(row[13]),
	}
}

func scanVoiceClip(row []any) VoiceClipRecord {
	return VoiceClipRecord{
		ID:         asStr(row[0]),
		MatchID:    asStr(row[1]),
		UserID:     asStr(row[2]),
		Username:   asStr(row[3]),
		Slot:       asInt(row[4]),
		Team:       asInt(row[5]),
		Channel:    asStr(row[6]),
		StartMs:    asInt(row[7]),
		DurationMs: asInt(row[8]),
		MimeType:   asStr(row[9]),
		StorageKey: asStr(row[10]),
		SizeBytes:  asInt(row[11]),
		CreatedAt:  asStr(row[12]),
	}
}

const matchRecordCols = `id, room_code, room_name, mode, winner_name, duration_sec, player_count, started_at, ended_at, replay_key, replay_bytes, players_json, highlights_json, voice_clip_count`

func (c *Client) SaveVoiceClips(ctx context.Context, matchID string, clips []VoiceClipRecord) error {
	if len(clips) == 0 {
		return nil
	}
	now := time.Now().UTC().Format(time.RFC3339)
	saved := 0
	for _, cl := range clips {
		cid := strings.TrimSpace(cl.ID)
		if cid == "" {
			cid = uuid.NewString()
		}
		created := cl.CreatedAt
		if created == "" {
			created = now
		}
		_, _, err := c.query(ctx,
			`INSERT INTO match_voice_clips (id, match_id, user_id, username, slot, team, channel, start_ms, duration_ms, mime_type, storage_key, size_bytes, created_at)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			cid, matchID, cl.UserID, cl.Username, fmt.Sprint(cl.Slot), fmt.Sprint(cl.Team),
			cl.Channel, fmt.Sprint(cl.StartMs), fmt.Sprint(cl.DurationMs), cl.MimeType,
			cl.StorageKey, fmt.Sprint(cl.SizeBytes), created)
		if err != nil {
			return err
		}
		saved++
	}
	if saved > 0 {
		_, _, _ = c.query(ctx,
			`UPDATE match_history SET voice_clip_count = (SELECT COUNT(*) FROM match_voice_clips WHERE match_id = ?) WHERE id = ?`,
			matchID, matchID)
	}
	return nil
}

func (c *Client) ListMatches(ctx context.Context, limit int) ([]MatchRecord, error) {
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	rows, _, err := c.query(ctx,
		`SELECT `+matchRecordCols+` FROM match_history ORDER BY ended_at DESC LIMIT ?`,
		fmt.Sprint(limit))
	if err != nil {
		return nil, err
	}
	out := make([]MatchRecord, 0, len(rows))
	for _, r := range rows {
		if len(r) >= 14 {
			out = append(out, scanMatchRecord(r))
		}
	}
	return out, nil
}

func (c *Client) GetMatch(ctx context.Context, matchID string) (MatchRecord, []VoiceClipRecord, error) {
	rows, _, err := c.query(ctx,
		`SELECT `+matchRecordCols+` FROM match_history WHERE id = ? LIMIT 1`, matchID)
	if err != nil {
		return MatchRecord{}, nil, err
	}
	if len(rows) == 0 || len(rows[0]) < 14 {
		return MatchRecord{}, nil, ErrNotFound
	}
	m := scanMatchRecord(rows[0])
	vRows, _, err := c.query(ctx,
		`SELECT id, match_id, user_id, username, slot, team, channel, start_ms, duration_ms, mime_type, storage_key, size_bytes, created_at
		 FROM match_voice_clips WHERE match_id = ? ORDER BY start_ms ASC, id ASC`, matchID)
	if err != nil {
		return m, nil, err
	}
	clips := make([]VoiceClipRecord, 0, len(vRows))
	for _, vr := range vRows {
		if len(vr) >= 13 {
			clips = append(clips, scanVoiceClip(vr))
		}
	}
	return m, clips, nil
}

// --- In-Memory Store (local dev & unit tests when D1 env vars are unset) ---

type MemoryStore struct {
	mu            sync.Mutex
	users         map[string]User // id -> User
	bySub         map[string]string
	sessions      map[string]struct {
		userID string
		exp    time.Time
	}
	claims        map[string]bool
	lastClaim     map[string]time.Time
	lastSoloClaim map[string]time.Time
	matches       []MatchRecord
	voiceClips    map[string][]VoiceClipRecord
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		users:         make(map[string]User),
		bySub:         make(map[string]string),
		sessions:      make(map[string]struct{ userID string; exp time.Time }),
		claims:        make(map[string]bool),
		lastClaim:     make(map[string]time.Time),
		lastSoloClaim: make(map[string]time.Time),
		voiceClips:    make(map[string][]VoiceClipRecord),
	}
}

func (m *MemoryStore) SignInGoogle(_ context.Context, sub, email, preferredName string, localCoins, localEarnedCoins int, localOwned []string, localDefaultWpn string, localOwnedJetpacks []string, localDefaultJetpack, tokenHash string, expiresAt time.Time) (User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC().Format(time.RFC3339)
	if uid, ok := m.bySub[sub]; ok {
		u := m.users[uid]
		mergedOwned, ownedChanged := mergeOwned(u.OwnedWeapons, localOwned)
		mergedJets, jetsChanged := mergeOwnedJetpacks(u.OwnedJetpacks, localOwnedJetpacks)
		earnedAdd := localEarnedCoins
		if earnedAdd < 0 {
			earnedAdd = 0
		}
		if earnedAdd > 300 {
			earnedAdd = 300
		}
		if ownedChanged || jetsChanged || earnedAdd > 0 {
			u.OwnedWeapons = mergedOwned
			u.OwnedJetpacks = mergedJets
			u.Coins += earnedAdd
			if u.DefaultWeaponID == "smg" && localDefaultWpn != "" && contains(u.OwnedWeapons, localDefaultWpn) {
				u.DefaultWeaponID = localDefaultWpn
			}
			if u.DefaultJetpackID == "starter" && localDefaultJetpack != "" && contains(u.OwnedJetpacks, localDefaultJetpack) {
				u.DefaultJetpackID = localDefaultJetpack
			}
			u.UpdatedAt = now
			m.users[uid] = u
		}
		m.sessions[tokenHash] = struct {
			userID string
			exp    time.Time
		}{uid, expiresAt}
		return u, nil
	}
	coins := localCoins
	if coins < 10 {
		coins = 10
	}
	if coins > 500 {
		coins = 500
	}
	cleanPref := strings.ToLower(strings.TrimSpace(preferredName))
	name := sanitizeUsername(preferredName, "")
	if name == "" || strings.HasPrefix(cleanPref, "lagospilot") || strings.HasPrefix(cleanPref, "pilot_") {
		name = "pilot_" + strings.ReplaceAll(uuid.NewString()[:6], "-", "")
	}
	for m.usernameTakenLocked(name, "") {
		if len(name) > 12 {
			name = name[:12]
		}
		name = name + "_" + uuid.NewString()[:3]
	}
	owned := sanitizeOwned(localOwned)
	defWpn := "smg"
	if localDefaultWpn != "" && contains(owned, localDefaultWpn) {
		defWpn = localDefaultWpn
	}
	ownedJets := sanitizeOwnedJetpacks(localOwnedJetpacks)
	defJet := "starter"
	if localDefaultJetpack != "" && contains(ownedJets, localDefaultJetpack) {
		defJet = localDefaultJetpack
	}
	u := User{
		ID:               uuid.NewString(),
		GoogleSub:        sub,
		Email:            email,
		Username:         name,
		Coins:            coins,
		OwnedWeapons:     owned,
		DefaultWeaponID:  defWpn,
		OwnedJetpacks:    ownedJets,
		DefaultJetpackID: defJet,
		CreatedAt:        now,
		UpdatedAt:        now,
	}
	m.users[u.ID] = u
	m.bySub[sub] = u.ID
	m.sessions[tokenHash] = struct {
		userID string
		exp    time.Time
	}{u.ID, expiresAt}
	return u, nil
}

func (m *MemoryStore) SyncProfile(_ context.Context, userID string, req SyncProfileRequest) (User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.users[userID]
	if !ok {
		return User{}, ErrNotFound
	}
	if !req.LegacyMerge {
		return u, nil
	}
	mergedOwned, changed := mergeOwned(u.OwnedWeapons, req.LocalOwnedWeapons)
	if changed {
		u.OwnedWeapons = mergedOwned
	}
	mergedJets, jetsChanged := mergeOwnedJetpacks(u.OwnedJetpacks, req.LocalOwnedJetpacks)
	if jetsChanged {
		u.OwnedJetpacks = mergedJets
		changed = true
	}
	localCoins := req.LocalCoins
	if localCoins > 500 {
		localCoins = 500
	}
	if localCoins > u.Coins {
		u.Coins = localCoins
		changed = true
	}
	if u.DefaultWeaponID == "smg" && req.DefaultWeaponID != "" && req.DefaultWeaponID != "smg" && contains(u.OwnedWeapons, req.DefaultWeaponID) {
		u.DefaultWeaponID = req.DefaultWeaponID
		changed = true
	}
	if u.DefaultJetpackID == "starter" && req.DefaultJetpackID != "" && req.DefaultJetpackID != "starter" && contains(u.OwnedJetpacks, req.DefaultJetpackID) {
		u.DefaultJetpackID = req.DefaultJetpackID
		changed = true
	}
	if changed {
		u.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
		m.users[userID] = u
	}
	return u, nil
}

func (m *MemoryStore) usernameTakenLocked(name, excludeID string) bool {
	low := strings.ToLower(name)
	for id, u := range m.users {
		if id != excludeID && strings.ToLower(u.Username) == low {
			return true
		}
	}
	return false
}

func (m *MemoryStore) GetUserBySession(_ context.Context, tokenHash string) (User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.sessions[tokenHash]
	if !ok || time.Now().After(s.exp) {
		return User{}, ErrNotFound
	}
	u, ok := m.users[s.userID]
	if !ok {
		return User{}, ErrNotFound
	}
	return u, nil
}

func (m *MemoryStore) DeleteSession(_ context.Context, tokenHash string) error {
	m.mu.Lock()
	delete(m.sessions, tokenHash)
	m.mu.Unlock()
	return nil
}

func (m *MemoryStore) IsUsernameTaken(_ context.Context, username, excludeUserID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.usernameTakenLocked(username, excludeUserID), nil
}

func (m *MemoryStore) UpdateUsername(_ context.Context, userID, username string) (User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.users[userID]
	if !ok {
		return User{}, ErrNotFound
	}
	if m.usernameTakenLocked(username, userID) {
		return User{}, ErrUsernameUsed
	}
	u.Username = username
	u.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	m.users[userID] = u
	return u, nil
}

func (m *MemoryStore) BuyWeapon(_ context.Context, userID, weaponID string) (User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	wIdx := sim.WeaponIndexByID(weaponID)
	if wIdx < 0 {
		return User{}, ErrInvalidWpn
	}
	u, ok := m.users[userID]
	if !ok {
		return User{}, ErrNotFound
	}
	if contains(u.OwnedWeapons, weaponID) {
		return u, ErrAlreadyOwned
	}
	price := sim.Weapons[wIdx].Price
	if u.Coins < price {
		return User{}, ErrInsufficient
	}
	u.Coins -= price
	u.OwnedWeapons = append(u.OwnedWeapons, weaponID)
	u.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	m.users[userID] = u
	return u, nil
}

func (m *MemoryStore) EquipWeapon(_ context.Context, userID, weaponID string) (User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.users[userID]
	if !ok {
		return User{}, ErrNotFound
	}
	if !contains(u.OwnedWeapons, weaponID) {
		return User{}, ErrInvalidWpn
	}
	u.DefaultWeaponID = weaponID
	u.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	m.users[userID] = u
	return u, nil
}

func (m *MemoryStore) BuyJetpack(_ context.Context, userID, jetpackID string) (User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	jIdx := sim.JetpackIndexByID(jetpackID)
	if jIdx < 0 {
		return User{}, ErrInvalidWpn
	}
	u, ok := m.users[userID]
	if !ok {
		return User{}, ErrNotFound
	}
	if contains(u.OwnedJetpacks, jetpackID) {
		return u, ErrAlreadyOwned
	}
	price := sim.Jetpacks[jIdx].Price
	if u.Coins < price {
		return User{}, ErrInsufficient
	}
	u.Coins -= price
	u.OwnedJetpacks = append(u.OwnedJetpacks, jetpackID)
	u.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	m.users[userID] = u
	return u, nil
}

func (m *MemoryStore) EquipJetpack(_ context.Context, userID, jetpackID string) (User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.users[userID]
	if !ok {
		return User{}, ErrNotFound
	}
	if !contains(u.OwnedJetpacks, jetpackID) {
		return User{}, ErrInvalidWpn
	}
	u.DefaultJetpackID = jetpackID
	u.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	m.users[userID] = u
	return u, nil
}

func (m *MemoryStore) ClaimReward(_ context.Context, userID, claimID string, amount int) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.claims[claimID] {
		return 0, ErrDupClaim
	}
	if last, ok := m.lastClaim[userID]; ok && time.Since(last) < 12*time.Second {
		return 0, ErrRateLimited
	}
	u, ok := m.users[userID]
	if !ok {
		return 0, ErrNotFound
	}
	m.claims[claimID] = true
	m.lastClaim[userID] = time.Now()
	u.Coins += amount
	m.users[userID] = u
	return u.Coins, nil
}

func (m *MemoryStore) ClaimSoloCoins(_ context.Context, userID, claimID string, amount int) (User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !strings.HasPrefix(claimID, "solo_") {
		claimID = "solo_" + claimID
	}
	if amount < 1 {
		return User{}, errors.New("amount must be positive")
	}
	if amount > 60 {
		amount = 60
	}
	u, ok := m.users[userID]
	if !ok {
		return User{}, ErrNotFound
	}
	if m.claims[claimID] {
		return u, ErrDupClaim
	}
	if last, ok := m.lastSoloClaim[userID]; ok && time.Since(last) < 3*time.Second {
		return User{}, ErrRateLimited
	}
	m.claims[claimID] = true
	m.lastSoloClaim[userID] = time.Now()
	u.Coins += amount
	u.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	m.users[userID] = u
	return u, nil
}

func (m *MemoryStore) RecordMatch(_ context.Context, summary MatchSummary) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC().Format(time.RFC3339)
	matchID := strings.TrimSpace(summary.ID)
	if matchID == "" {
		matchID = uuid.NewString()
	}
	rec := MatchRecord{
		ID:             matchID,
		RoomCode:       summary.RoomCode,
		RoomName:       summary.RoomName,
		Mode:           summary.Mode,
		WinnerName:     summary.WinnerName,
		DurationSec:    summary.DurationSec,
		PlayerCount:    summary.PlayerCount,
		StartedAt:      summary.StartedAt,
		EndedAt:        now,
		ReplayKey:      summary.ReplayKey,
		ReplayBytes:    summary.ReplayBytes,
		HasReplay:      summary.ReplayKey != "",
		Players:        safeJSONRaw(summary.PlayersJSON),
		Highlights:     safeJSONRaw(summary.HighlightsJSON),
		VoiceClipCount: len(m.voiceClips[matchID]),
	}
	m.matches = append([]MatchRecord{rec}, m.matches...)
	for _, p := range summary.Players {
		if p.UserID == "" {
			continue
		}
		if u, ok := m.users[p.UserID]; ok {
			u.Coins += p.Kills
			u.TotalKills += p.Kills
			u.TotalDeaths += p.Deaths
			u.MatchesPlayed++
			if p.Won {
				u.Wins++
			}
			m.users[p.UserID] = u
		}
	}
	return nil
}

func (m *MemoryStore) SaveVoiceClips(_ context.Context, matchID string, clips []VoiceClipRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC().Format(time.RFC3339)
	for _, cl := range clips {
		if cl.ID == "" {
			cl.ID = uuid.NewString()
		}
		if cl.CreatedAt == "" {
			cl.CreatedAt = now
		}
		cl.MatchID = matchID
		m.voiceClips[matchID] = append(m.voiceClips[matchID], cl)
	}
	for i := range m.matches {
		if m.matches[i].ID == matchID {
			m.matches[i].VoiceClipCount = len(m.voiceClips[matchID])
			break
		}
	}
	return nil
}

func (m *MemoryStore) ListMatches(_ context.Context, limit int) ([]MatchRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	n := len(m.matches)
	if n > limit {
		n = limit
	}
	out := make([]MatchRecord, n)
	copy(out, m.matches[:n])
	return out, nil
}

func (m *MemoryStore) GetMatch(_ context.Context, matchID string) (MatchRecord, []VoiceClipRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, rec := range m.matches {
		if rec.ID == matchID {
			cl := m.voiceClips[matchID]
			cp := make([]VoiceClipRecord, len(cl))
			copy(cp, cl)
			return rec, cp, nil
		}
	}
	return MatchRecord{}, nil, ErrNotFound
}

func (m *MemoryStore) AddOnlineLeaveStats(_ context.Context, userID string, kills, deaths int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if userID == "" || (kills <= 0 && deaths <= 0) {
		return nil
	}
	if u, ok := m.users[userID]; ok {
		if kills > 0 {
			u.Coins += kills
			u.TotalKills += kills
		}
		if deaths > 0 {
			u.TotalDeaths += deaths
		}
		u.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
		m.users[userID] = u
	}
	return nil
}
