package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/naija-ads/lagos-skies-server/internal/d1"
)

type fakeVerifier struct{}

func (fakeVerifier) Verify(_ context.Context, raw string) (GoogleIdentity, error) {
	if raw == "good-tok" {
		return GoogleIdentity{Subject: "sub-123", Email: "pilot@lagos.dev", Name: "EkoPilot", EmailVerified: true}, nil
	}
	return GoogleIdentity{}, http.ErrAbortHandler
}

func TestGoogleAuthUsernameAndArmoryFlow(t *testing.T) {
	store := d1.NewMemoryStore()
	h := &Handler{Store: store, Verifier: fakeVerifier{}}

	// 1. Sign in with Google
	body := `{"id_token":"good-tok","local_coins":30,"local_owned_weapons":["smg"]}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/google", bytes.NewBufferString(body))
	rec := httptest.NewRecorder()
	h.GoogleSignIn(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("signin failed: %d %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Token string  `json:"token"`
		User  d1.User `json:"user"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	if resp.Token == "" || resp.User.Coins != 30 {
		t.Fatalf("unexpected signin resp: %+v", resp)
	}

	// 2. Update username
	req = httptest.NewRequest(http.MethodPost, "/api/v1/profile/username", bytes.NewBufferString(`{"username":"LagosAce_99"}`))
	req.Header.Set("Authorization", "Bearer "+resp.Token)
	rec = httptest.NewRecorder()
	h.UpdateUsername(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("username update failed: %d %s", rec.Code, rec.Body.String())
	}

	// 2b. CheckUsername reports taken for LagosAce_99 (other user) and available for a new callsign
	req = httptest.NewRequest(http.MethodGet, "/api/v1/profile/check-username?username=LagosAce_99", nil)
	rec = httptest.NewRecorder()
	h.CheckUsername(rec, req)
	var chk1 struct{ Available bool `json:"available"` }
	_ = json.Unmarshal(rec.Body.Bytes(), &chk1)
	if chk1.Available {
		t.Fatalf("expected LagosAce_99 to be unavailable to anonymous check")
	}
	req = httptest.NewRequest(http.MethodGet, "/api/v1/profile/check-username?username=EkoSniper7", nil)
	rec = httptest.NewRecorder()
	h.CheckUsername(rec, req)
	var chk2 struct{ Available bool `json:"available"` }
	_ = json.Unmarshal(rec.Body.Bytes(), &chk2)
	if !chk2.Available {
		t.Fatalf("expected EkoSniper7 to be available")
	}

	// 3. Buy 9ja Sidearm (12 coins -> 18 left)
	req = httptest.NewRequest(http.MethodPost, "/api/v1/armory/buy", bytes.NewBufferString(`{"weapon_id":"pistol"}`))
	req.Header.Set("Authorization", "Bearer "+resp.Token)
	rec = httptest.NewRecorder()
	h.BuyWeapon(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("buy weapon failed: %d %s", rec.Code, rec.Body.String())
	}

	// 4. Claim reward (+4 coins -> 22 left)
	req = httptest.NewRequest(http.MethodPost, "/api/v1/wallet/reward", bytes.NewBufferString(`{"claim_id":"claim-1"}`))
	req.Header.Set("Authorization", "Bearer "+resp.Token)
	rec = httptest.NewRecorder()
	h.ClaimReward(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("claim reward failed: %d %s", rec.Code, rec.Body.String())
	}
	var rew struct{ Coins int `json:"coins"` }
	_ = json.Unmarshal(rec.Body.Bytes(), &rew)
	if rew.Coins != 22 {
		t.Fatalf("expected 22 coins, got %d", rew.Coins)
	}
}
