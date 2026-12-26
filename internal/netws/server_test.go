package netws

import (
	"bytes"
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
	"github.com/naija-ads/lagos-skies-server/internal/protocol"
	"github.com/naija-ads/lagos-skies-server/internal/sim"
)

func buildJoinFrame(action, mode uint8, code, roomName, name, token string) []byte {
	buf := make([]byte, 0, 128)
	buf = append(buf, protocol.OpCJoinRoom, action, mode, 3, 0, 8, 0, 0x01, 0, 0)
	buf = protocol.AppendString(buf, code, protocol.MaxCodeLen)
	buf = protocol.AppendString(buf, roomName, protocol.MaxRoomNameLen)
	buf = protocol.AppendString(buf, name, protocol.MaxNameLen)
	buf = protocol.AppendString(buf, token, protocol.MaxTokenLen)
	return buf
}

func TestServeWSRequiresGoogleAuth(t *testing.T) {
	store := d1.NewMemoryStore()
	authHandler := &auth.Handler{Store: store}
	arena := sim.NewLagosArena()
	tracker := metrics.NewTracker(1800)
	defer tracker.Stop()
	mm := matchmaker.NewManager(arena, store, tracker, 10, 40)
	defer mm.StopAll()
	wsSrv := NewServer(mm, authHandler, tracker, []string{"*"})
	defer wsSrv.Close()

	ts := httptest.NewServer(http.HandlerFunc(wsSrv.ServeWS))
	defer ts.Close()
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http")

	dial := func(t *testing.T) *websocket.Conn {
		t.Helper()
		c, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			t.Fatalf("dial failed: %v", err)
		}
		return c
	}

	// 1. Empty token rejected for Quick Play, Create, and Join Code
	for _, tc := range []struct {
		name   string
		action uint8
		code   string
	}{
		{"empty_quick", protocol.JoinActionQuickPlay, ""},
		{"empty_create", protocol.JoinActionCreate, ""},
		{"empty_join_code", protocol.JoinActionJoinCode, "ABCDE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := dial(t)
			defer conn.Close()
			if err := conn.WriteMessage(websocket.BinaryMessage, buildJoinFrame(tc.action, protocol.ModeFFA, tc.code, "Room1", "Guest", "")); err != nil {
				t.Fatalf("write failed: %v", err)
			}
			_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			_, msg, err := conn.ReadMessage()
			if err != nil {
				t.Fatalf("read failed: %v", err)
			}
			if len(msg) < 2 || msg[0] != protocol.OpSError || msg[1] != protocol.ErrCodeAuthRequired {
				t.Fatalf("expected OpSError/ErrCodeAuthRequired(%d), got %v", protocol.ErrCodeAuthRequired, msg)
			}
		})
	}

	// 2. Invalid token rejected
	t.Run("invalid_token", func(t *testing.T) {
		conn := dial(t)
		defer conn.Close()
		if err := conn.WriteMessage(websocket.BinaryMessage, buildJoinFrame(protocol.JoinActionCreate, protocol.ModeFFA, "", "Room1", "Guest", "bad-token-123")); err != nil {
			t.Fatalf("write failed: %v", err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("read failed: %v", err)
		}
		if len(msg) < 2 || msg[0] != protocol.OpSError || msg[1] != protocol.ErrCodeAuthRequired {
			t.Fatalf("expected OpSError/ErrCodeAuthRequired(%d), got %v", protocol.ErrCodeAuthRequired, msg)
		}
	})

	// 3. Default placeholder username rejected until user sets a custom callsign
	t.Run("default_username_rejected", func(t *testing.T) {
		tok, tokHash, err := auth.NewSessionToken()
		if err != nil {
			t.Fatalf("token gen failed: %v", err)
		}
		if _, err := store.SignInGoogle(context.Background(), "sub-ws-default", "new@lagos.dev", "LagosPilot42", 10, 0, []string{"smg"}, "smg", []string{"starter"}, "starter", tokHash, time.Now().Add(time.Hour)); err != nil {
			t.Fatalf("seed user failed: %v", err)
		}
		conn := dial(t)
		defer conn.Close()
		if err := conn.WriteMessage(websocket.BinaryMessage, buildJoinFrame(protocol.JoinActionCreate, protocol.ModeFFA, "", "EkoRoom", "Ignored", tok)); err != nil {
			t.Fatalf("write failed: %v", err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("read failed: %v", err)
		}
		if len(msg) < 2 || msg[0] != protocol.OpSError || msg[1] != protocol.ErrCodeUsernameRequired {
			t.Fatalf("expected OpSError/ErrCodeUsernameRequired(%d), got %v", protocol.ErrCodeUsernameRequired, msg)
		}
	})

	// 4. Valid Google-backed session with custom username succeeds and returns OpSRoomJoined
	t.Run("valid_session_create_room", func(t *testing.T) {
		tok, tokHash, err := auth.NewSessionToken()
		if err != nil {
			t.Fatalf("token gen failed: %v", err)
		}
		if _, err := store.SignInGoogle(context.Background(), "sub-ws-1", "ace@lagos.dev", "LagosAce", 20, 0, []string{"smg"}, "smg", []string{"starter"}, "starter", tokHash, time.Now().Add(time.Hour)); err != nil {
			t.Fatalf("seed user failed: %v", err)
		}
		conn := dial(t)
		defer conn.Close()
		if err := conn.WriteMessage(websocket.BinaryMessage, buildJoinFrame(protocol.JoinActionCreate, protocol.ModeFFA, "", "EkoRoom", "Ignored", tok)); err != nil {
			t.Fatalf("write failed: %v", err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("read failed: %v", err)
		}
		if len(msg) < 2 || msg[0] != protocol.OpSRoomJoined {
			t.Fatalf("expected OpSRoomJoined(%d), got %v", protocol.OpSRoomJoined, msg)
		}
	})
}

func TestCreateRoomHTTPAndLobbyWSSpectateFlow(t *testing.T) {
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
	mux.HandleFunc("/api/v1/rooms", wsSrv.HandleRooms)
	mux.HandleFunc("/ws/lobby", wsSrv.ServeLobbyWS)
	mux.HandleFunc("/ws", wsSrv.ServeWS)
	ts := httptest.NewServer(mux)
	defer ts.Close()

	tok, tokHash, err := auth.NewSessionToken()
	if err != nil {
		t.Fatalf("token gen failed: %v", err)
	}
	if _, err := store.SignInGoogle(context.Background(), "sub-lobby-1", "host@lagos.dev", "EkoHost", 10, 0, []string{"smg"}, "smg", []string{"starter"}, "starter", tokHash, time.Now().Add(time.Hour)); err != nil {
		t.Fatalf("seed user failed: %v", err)
	}

	// 1. Connect to /ws/lobby and verify immediate empty snapshot
	lobbyURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws/lobby"
	lobbyConn, _, err := websocket.DefaultDialer.Dial(lobbyURL, nil)
	if err != nil {
		t.Fatalf("lobby dial failed: %v", err)
	}
	defer lobbyConn.Close()
	_ = lobbyConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, initialRaw, err := lobbyConn.ReadMessage()
	if err != nil {
		t.Fatalf("lobby initial read failed: %v", err)
	}
	var initialMsg struct {
		Type  string `json:"type"`
		Rooms []any  `json:"rooms"`
	}
	if err := json.Unmarshal(initialRaw, &initialMsg); err != nil || initialMsg.Type != "rooms" || len(initialMsg.Rooms) != 0 {
		t.Fatalf("unexpected initial lobby msg: %s", string(initialRaw))
	}

	// 2. Create room via POST /api/v1/rooms without joining yet
	reqBody := bytes.NewBufferString(`{"name":"Lekki Royale","mode":"tdm","time_min":5,"kill_limit":25,"max_players":4,"is_private":false}`)
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/rooms", reqBody)
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /api/v1/rooms failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 Created, got %d", resp.StatusCode)
	}
	var created struct {
		Code string `json:"code"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil || len(created.Code) < 3 {
		t.Fatalf("bad create response: %+v err=%v", created, err)
	}

	// 3. /ws/lobby automatically pushes the new room with 0 players
	_ = lobbyConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, pushRaw, err := lobbyConn.ReadMessage()
	if err != nil {
		t.Fatalf("lobby push read failed: %v", err)
	}
	if !strings.Contains(string(pushRaw), created.Code) || !strings.Contains(string(pushRaw), "Lekki Royale") {
		t.Fatalf("lobby push missing created room %s: %s", created.Code, string(pushRaw))
	}

	// 4. Join as spectator via JoinActionSpectateCode
	gameURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"
	specConn, _, err := websocket.DefaultDialer.Dial(gameURL, nil)
	if err != nil {
		t.Fatalf("game ws dial failed: %v", err)
	}
	defer specConn.Close()
	if err := specConn.WriteMessage(websocket.BinaryMessage, buildJoinFrame(protocol.JoinActionSpectateCode, protocol.ModeFFA, created.Code, "", "Ignored", tok)); err != nil {
		t.Fatalf("write spectate frame failed: %v", err)
	}
	_ = specConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, joinedMsg, err := specConn.ReadMessage()
	if err != nil {
		t.Fatalf("read OpSRoomJoined failed: %v", err)
	}
	if len(joinedMsg) < 3 || joinedMsg[0] != protocol.OpSRoomJoined || joinedMsg[1] != protocol.SlotSpectator || joinedMsg[2] != protocol.TeamSpectator {
		t.Fatalf("expected spectator OpSRoomJoined (255/254), got %v", joinedMsg)
	}

	// 5. /ws/lobby pushes updated spectators=1 automatically
	_ = lobbyConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, pushSpecRaw, err := lobbyConn.ReadMessage()
	if err != nil {
		t.Fatalf("lobby spectator update read failed: %v", err)
	}
	if !strings.Contains(string(pushSpecRaw), `"spectators":1`) {
		t.Fatalf("expected spectators:1 in lobby push, got %s", string(pushSpecRaw))
	}
}
