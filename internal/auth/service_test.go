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

	// 5. Claim solo coins (+15 -> 37) and verify idempotent replay + no interference with rewarded ads
	req = httptest.NewRequest(http.MethodPost, "/api/v1/wallet/solo", bytes.NewBufferString(`{"claim_id":"solo_m1","coins":15}`))
	req.Header.Set("Authorization", "Bearer "+resp.Token)
	rec = httptest.NewRecorder()
	h.ClaimSoloCoins(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("claim solo coins failed: %d %s", rec.Code, rec.Body.String())
	}
	var soloResp struct {
		Coins int     `json:"coins"`
		User  d1.User `json:"user"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &soloResp)
	if soloResp.Coins != 37 || soloResp.User.Coins != 37 {
		t.Fatalf("expected 37 coins after solo sync, got %+v", soloResp)
	}
	// Duplicate solo claim must NOT double-credit
	req = httptest.NewRequest(http.MethodPost, "/api/v1/wallet/solo", bytes.NewBufferString(`{"claim_id":"solo_m1","coins":15}`))
	req.Header.Set("Authorization", "Bearer "+resp.Token)
	rec = httptest.NewRecorder()
	h.ClaimSoloCoins(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("duplicate solo claim should return 200, got %d", rec.Code)
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &soloResp)
	if soloResp.Coins != 37 {
		t.Fatalf("duplicate solo claim double-credited: got %d", soloResp.Coins)
	}

	// 6. Second device (fresh browser with default 10 coins, 0 earned) signs in -> gets exact cloud 37 coins & ["smg","pistol"]
	body2 := `{"id_token":"good-tok","local_coins":10,"local_earned_coins":0,"local_owned_weapons":["smg"]}`
	req = httptest.NewRequest(http.MethodPost, "/api/v1/auth/google", bytes.NewBufferString(body2))
	rec = httptest.NewRecorder()
	h.GoogleSignIn(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("second device signin failed: %d %s", rec.Code, rec.Body.String())
	}
	var resp2 struct {
		Token string  `json:"token"`
		User  d1.User `json:"user"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &resp2)
	if resp2.User.Coins != 37 || len(resp2.User.OwnedWeapons) != 2 {
		t.Fatalf("second device did not receive cloud state: %+v", resp2.User)
	}

	// 7. Device 2 buys shotgun (25 coins -> 12 left), Device 1 refreshes /api/v1/auth/me and sees shotgun + 12 coins!
	req = httptest.NewRequest(http.MethodPost, "/api/v1/armory/buy", bytes.NewBufferString(`{"weapon_id":"shotgun"}`))
	req.Header.Set("Authorization", "Bearer "+resp2.Token)
	rec = httptest.NewRecorder()
	h.BuyWeapon(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("device 2 buy shotgun failed: %d %s", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
	req.Header.Set("Authorization", "Bearer "+resp.Token)
	rec = httptest.NewRecorder()
	h.Me(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("device 1 /auth/me failed: %d %s", rec.Code, rec.Body.String())
	}
	var meResp struct{ User d1.User `json:"user"` }
	_ = json.Unmarshal(rec.Body.Bytes(), &meResp)
	if meResp.User.Coins != 12 || len(meResp.User.OwnedWeapons) != 3 {
		t.Fatalf("device 1 did not sync shotgun/coins via /auth/me: %+v", meResp.User)
	}

	// 8. Legacy pre-sync device merges unsynced local weapon + higher coins via /api/v1/profile/sync
	req = httptest.NewRequest(http.MethodPost, "/api/v1/profile/sync", bytes.NewBufferString(`{"legacy_merge":true,"local_coins":60,"local_owned_weapons":["smg","rifle"],"default_weapon_id":"rifle"}`))
	req.Header.Set("Authorization", "Bearer "+resp.Token)
	rec = httptest.NewRecorder()
	h.SyncProfile(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("legacy sync failed: %d %s", rec.Code, rec.Body.String())
	}
	var syncResp struct{ User d1.User `json:"user"` }
	_ = json.Unmarshal(rec.Body.Bytes(), &syncResp)
	if syncResp.User.Coins != 60 || len(syncResp.User.OwnedWeapons) != 4 || syncResp.User.DefaultWeaponID != "rifle" {
		t.Fatalf("unexpected legacy sync result: %+v", syncResp.User)
	}

	// 9. Buy & equip Eko Turbo Mk-II dash jetpack (30 coins -> 30 left) and verify /auth/me syncs it
	req = httptest.NewRequest(http.MethodPost, "/api/v1/armory/buy-jetpack", bytes.NewBufferString(`{"jetpack_id":"eko_dash"}`))
	req.Header.Set("Authorization", "Bearer "+resp.Token)
	rec = httptest.NewRecorder()
	h.BuyJetpack(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("buy jetpack failed: %d %s", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodPost, "/api/v1/armory/equip-jetpack", bytes.NewBufferString(`{"jetpack_id":"eko_dash"}`))
	req.Header.Set("Authorization", "Bearer "+resp.Token)
	rec = httptest.NewRecorder()
	h.EquipJetpack(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("equip jetpack failed: %d %s", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
	req.Header.Set("Authorization", "Bearer "+resp2.Token)
	rec = httptest.NewRecorder()
	h.Me(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("device 2 /auth/me failed: %d %s", rec.Code, rec.Body.String())
	}
	var meJet struct{ User d1.User `json:"user"` }
	_ = json.Unmarshal(rec.Body.Bytes(), &meJet)
	if meJet.User.Coins != 30 || meJet.User.DefaultJetpackID != "eko_dash" || len(meJet.User.OwnedJetpacks) != 2 {
		t.Fatalf("device 2 did not receive synced jetpack: %+v", meJet.User)
	}
}
