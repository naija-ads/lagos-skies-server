package netws

import (
	"context"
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
		if _, err := store.SignInGoogle(context.Background(), "sub-ws-default", "new@lagos.dev", "LagosPilot42", 10, []string{"smg"}, tokHash, time.Now().Add(time.Hour)); err != nil {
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
		if _, err := store.SignInGoogle(context.Background(), "sub-ws-1", "ace@lagos.dev", "LagosAce", 20, []string{"smg"}, tokHash, time.Now().Add(time.Hour)); err != nil {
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
