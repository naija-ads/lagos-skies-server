package netws

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/naija-ads/lagos-skies-server/internal/auth"
	"github.com/naija-ads/lagos-skies-server/internal/d1"
	"github.com/naija-ads/lagos-skies-server/internal/matchmaker"
	"github.com/naija-ads/lagos-skies-server/internal/metrics"
	"github.com/naija-ads/lagos-skies-server/internal/sim"
)

func TestServeVoiceWSSignalingAndSpeakingState(t *testing.T) {
	store := d1.NewMemoryStore()
	authHandler := &auth.Handler{Store: store}
	arena := sim.NewLagosArena()
	tracker := metrics.NewTracker(1800)
	defer tracker.Stop()
	mm := matchmaker.NewManager(arena, store, tracker, 10, 40)
	defer mm.StopAll()
	wsSrv := NewServer(mm, authHandler, tracker, []string{"*"})
	defer wsSrv.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("/ws/voice", wsSrv.ServeVoiceWS)
	ts := httptest.NewServer(mux)
	defer ts.Close()
	voiceURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws/voice"

	seedUser := func(sub, email, uname string) string {
		tok, hash, err := auth.NewSessionToken()
		if err != nil {
			t.Fatalf("token gen: %v", err)
		}
		if _, err := store.SignInGoogle(context.Background(), sub, email, uname, 10, 0, []string{"smg"}, "smg", []string{"starter"}, "starter", hash, time.Now().Add(time.Hour)); err != nil {
			t.Fatalf("seed user: %v", err)
		}
		return tok
	}

	tokA := seedUser("v-sub-a", "a@lagos.dev", "AlphaVox")
	tokB := seedUser("v-sub-b", "b@lagos.dev", "BravoVox")
	tokC := seedUser("v-sub-c", "c@lagos.dev", "OtherRoom")

	readJSON := func(c *websocket.Conn) map[string]any {
		t.Helper()
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, raw, err := c.ReadMessage()
		if err != nil {
			t.Fatalf("read failed: %v", err)
		}
		var out map[string]any
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("unmarshal %q: %v", string(raw), err)
		}
		return out
	}

	// 1. Unauthenticated join rejected
	unauth, _, err := websocket.DefaultDialer.Dial(voiceURL, nil)
	if err != nil {
		t.Fatalf("dial unauth: %v", err)
	}
	_ = unauth.WriteJSON(map[string]any{"type": "join", "room": "VOX01", "token": ""})
	errMsg := readJSON(unauth)
	if errMsg["type"] != "error" {
		t.Fatalf("expected auth error, got %v", errMsg)
	}
	_ = unauth.Close()

	// 2. Alpha joins VOX01
	cA, _, err := websocket.DefaultDialer.Dial(voiceURL, nil)
	if err != nil {
		t.Fatalf("dial A: %v", err)
	}
	defer cA.Close()
	_ = cA.WriteJSON(map[string]any{"type": "join", "room": "VOX01", "token": tokA, "slot": 0, "team": 0})
	welA := readJSON(cA)
	if welA["type"] != "welcome" {
		t.Fatalf("expected welcome for A, got %v", welA)
	}
	idA, _ := welA["self_id"].(string)
	if idA == "" {
		t.Fatalf("missing self_id for A")
	}

	// 3. Bravo joins VOX01 -> Bravo sees Alpha in peers, Alpha receives peer_joined
	cB, _, err := websocket.DefaultDialer.Dial(voiceURL, nil)
	if err != nil {
		t.Fatalf("dial B: %v", err)
	}
	_ = cB.WriteJSON(map[string]any{"type": "join", "room": "VOX01", "token": tokB, "slot": 1, "team": 1})
	welB := readJSON(cB)
	if welB["type"] != "welcome" {
		t.Fatalf("expected welcome for B, got %v", welB)
	}
	idB, _ := welB["self_id"].(string)
	peersB, _ := welB["peers"].([]any)
	if len(peersB) != 1 {
		t.Fatalf("expected 1 existing peer for B, got %v", peersB)
	}
	joinedEvt := readJSON(cA)
	if joinedEvt["type"] != "peer_joined" {
		t.Fatalf("expected peer_joined on A, got %v", joinedEvt)
	}

	// 4. Charlie joins DIFFERENT room VOX02 -> isolated from VOX01
	cC, _, err := websocket.DefaultDialer.Dial(voiceURL, nil)
	if err != nil {
		t.Fatalf("dial C: %v", err)
	}
	defer cC.Close()
	_ = cC.WriteJSON(map[string]any{"type": "join", "room": "VOX02", "token": tokC, "slot": 0, "team": 0})
	welC := readJSON(cC)
	if peersC, _ := welC["peers"].([]any); len(peersC) != 0 {
		t.Fatalf("expected VOX02 to be isolated, got %v", peersC)
	}

	// 5. Alpha relays WebRTC offer signal to Bravo
	_ = cA.WriteJSON(map[string]any{
		"type":   "signal",
		"to":     idB,
		"signal": map[string]any{"type": "offer", "sdp": "v=0-fake-sdp"},
	})
	sigMsg := readJSON(cB)
	if sigMsg["type"] != "signal" || sigMsg["from"] != idA {
		t.Fatalf("expected signal from %s on B, got %v", idA, sigMsg)
	}

	// 6. Alpha unmutes and speaks -> both A and B receive peer_state with speaking=true
	_ = cA.WriteJSON(map[string]any{"type": "state", "muted": false, "speaking": true, "channel": "team"})
	stA := readJSON(cA)
	stB := readJSON(cB)
	if stA["type"] != "peer_state" || stB["type"] != "peer_state" {
		t.Fatalf("expected peer_state broadcast, got A=%v B=%v", stA, stB)
	}
	peerMap, _ := stB["peer"].(map[string]any)
	if peerMap["speaking"] != true || peerMap["channel"] != "team" || peerMap["name"] != "AlphaVox" {
		t.Fatalf("unexpected peer_state payload: %v", peerMap)
	}

	// 7. Bravo disconnects -> Alpha receives peer_left
	_ = cB.Close()
	leftMsg := readJSON(cA)
	if leftMsg["type"] != "peer_left" || leftMsg["id"] != idB {
		t.Fatalf("expected peer_left for %s, got %v", idB, leftMsg)
	}
}
