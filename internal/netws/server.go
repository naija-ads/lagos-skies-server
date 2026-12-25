package netws

import (
	"encoding/binary"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/naija-ads/lagos-skies-server/internal/auth"
	"github.com/naija-ads/lagos-skies-server/internal/matchmaker"
	"github.com/naija-ads/lagos-skies-server/internal/metrics"
	"github.com/naija-ads/lagos-skies-server/internal/protocol"
	"github.com/naija-ads/lagos-skies-server/internal/room"
)

const (
	MaxConnsPerIP = 6
	MaxPktsPerSec = 75
	ReadTimeout   = 75 * time.Second
	WriteTimeout  = 5 * time.Second
)

func isCriticalServerPacket(data []byte) bool {
	if len(data) == 0 {
		return false
	}
	switch data[0] {
	case protocol.OpSPlayerState, protocol.OpSClock:
		return false
	default:
		return true
	}
}

type Server struct {
	MM             *matchmaker.Manager
	Auth           *auth.Handler
	Tracker        *metrics.Tracker
	AllowedOrigins []string

	muIP   sync.Mutex
	ipConn map[string]int
}

func NewServer(mm *matchmaker.Manager, authHandler *auth.Handler, tracker *metrics.Tracker, allowedOrigins []string) *Server {
	return &Server{
		MM:             mm,
		Auth:           authHandler,
		Tracker:        tracker,
		AllowedOrigins: allowedOrigins,
		ipConn:         make(map[string]int),
	}
}

func (s *Server) checkOrigin(r *http.Request) bool {
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" || len(s.AllowedOrigins) == 0 {
		return true
	}
	for _, a := range s.AllowedOrigins {
		if a == "*" || strings.EqualFold(origin, a) {
			return true
		}
	}
	return strings.HasPrefix(origin, "http://localhost") || strings.HasPrefix(origin, "http://127.0.0.1")
}

func clientIP(r *http.Request) string {
	if xf := r.Header.Get("X-Forwarded-For"); xf != "" {
		parts := strings.Split(xf, ",")
		return strings.TrimSpace(parts[0])
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil {
		return host
	}
	return r.RemoteAddr
}

func (s *Server) ServeWS(w http.ResponseWriter, r *http.Request) {
	ip := clientIP(r)
	s.muIP.Lock()
	if s.ipConn[ip] >= MaxConnsPerIP {
		s.muIP.Unlock()
		http.Error(w, "too many connections", http.StatusTooManyRequests)
		return
	}
	s.ipConn[ip]++
	s.muIP.Unlock()
	defer func() {
		s.muIP.Lock()
		s.ipConn[ip]--
		if s.ipConn[ip] <= 0 {
			delete(s.ipConn, ip)
		}
		s.muIP.Unlock()
	}()

	upgrader := websocket.Upgrader{
		ReadBufferSize:  1024,
		WriteBufferSize: 1024,
		CheckOrigin:     s.checkOrigin,
	}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	if tc, ok := conn.UnderlyingConn().(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	defer conn.Close()
	conn.SetReadLimit(protocol.MaxFrameBytes)

	sendCh := make(chan []byte, 96)
	doneCh := make(chan struct{})
	var closeOnce sync.Once
	closeDone := func() { closeOnce.Do(func() { close(doneCh) }) }
	defer closeDone()

	// Takes an already-immutable payload slice (copied once by broadcast/caller) to avoid
	// N redundant heap allocations per broadcast in full 8-player rooms.
	sendFn := func(data []byte) bool {
		select {
		case sendCh <- data:
			return true
		case <-doneCh:
			return false
		default:
			// Under congestion, drop stale state/clock packets first so critical combat
			// events (hits, deaths, respawns, shots, crates) are never lost.
			if !isCriticalServerPacket(data) {
				return false
			}
			select {
			case <-sendCh:
			default:
			}
			select {
			case sendCh <- data:
				return true
			case <-doneCh:
				return false
			default:
				return false
			}
		}
	}

	// Write pump (serialized writes; drains burst packets with one deadline syscall)
	go func() {
		pingTicker := time.NewTicker(25 * time.Second)
		defer pingTicker.Stop()
		for {
			select {
			case <-doneCh:
				return
			case msg := <-sendCh:
				_ = conn.SetWriteDeadline(time.Now().Add(WriteTimeout))
				if err := conn.WriteMessage(websocket.BinaryMessage, msg); err != nil {
					closeDone()
					_ = conn.Close()
					return
				}
				// Drain immediately ready frames in the same burst (zero extra timer overhead)
				for drained := 0; drained < 15; drained++ {
					select {
					case nextMsg := <-sendCh:
						if err := conn.WriteMessage(websocket.BinaryMessage, nextMsg); err != nil {
							closeDone()
							_ = conn.Close()
							return
						}
					default:
						drained = 15
					}
				}
			case <-pingTicker.C:
				_ = conn.SetWriteDeadline(time.Now().Add(WriteTimeout))
				if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
					closeDone()
					_ = conn.Close()
					return
				}
			}
		}
	}()

	var activeRoom *room.Room
	client := &room.Client{SendFn: sendFn}
	defer func() {
		if activeRoom != nil {
			activeRoom.Leave(client)
		}
	}()

	// Token-bucket rate limit
	tokens := float64(MaxPktsPerSec)
	lastRefill := time.Now()
	sendErr := func(code uint8, msg string) {
		out := protocol.AppendError(make([]byte, 0, 64), code, msg)
		sendFn(out)
	}

	for {
		_ = conn.SetReadDeadline(time.Now().Add(ReadTimeout))
		msgType, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		if s.Tracker != nil {
			s.Tracker.AddIn(len(data))
		}
		if msgType != websocket.BinaryMessage || len(data) == 0 {
			continue
		}

		// Answer Ping IMMEDIATELY on the WS goroutine (zero room-queue latency!)
		if data[0] == protocol.OpCPing && len(data) == 5 {
			cmsec := binary.LittleEndian.Uint32(data[1:5])
			out := protocol.AppendPong(make([]byte, 0, 7), cmsec, 0)
			if sendFn(out) && s.Tracker != nil {
				s.Tracker.AddOut(len(out))
			}
			continue
		}

		now := time.Now()
		tokens += now.Sub(lastRefill).Seconds() * MaxPktsPerSec
		lastRefill = now
		if tokens > MaxPktsPerSec {
			tokens = MaxPktsPerSec
		}
		if tokens < 1.0 {
			continue
		}
		tokens -= 1.0

		if activeRoom == nil {
			if data[0] != protocol.OpCJoinRoom {
				sendErr(protocol.ErrCodeBadPacket, "Send JOIN_ROOM first")
				continue
			}
			msg, ok := protocol.DecodeJoinRoom(data)
			if !ok {
				sendErr(protocol.ErrCodeBadPacket, "Invalid join request")
				return
			}
			if msg.Token == "" || s.Auth == nil {
				sendErr(protocol.ErrCodeAuthRequired, "Sign in with Google to create or join an online room")
				continue
			}
			u, aErr := s.Auth.AuthenticateToken(r.Context(), msg.Token)
			if aErr != nil || u.ID == "" {
				sendErr(protocol.ErrCodeAuthRequired, "Sign in with Google to create or join an online room")
				continue
			}
			if auth.NeedsCustomUsername(u.Username) {
				sendErr(protocol.ErrCodeUsernameRequired, "Set a unique custom callsign before playing online")
				continue
			}
			userID := u.ID
			playerName := u.Username
			rm, errCode := s.MM.Join(msg, client, playerName, userID)
			if errCode != 0 {
				reason := "Could not join room"
				switch errCode {
				case protocol.ErrCodeNotFound:
					reason = "Room code not found"
				case protocol.ErrCodeRoomFull:
					reason = "Room is full"
				case protocol.ErrCodeServerBusy:
					reason = "Server is busy, try again"
				}
				sendErr(errCode, reason)
				continue
			}
			activeRoom = rm
			log.Printf("[ws] %s joined room %s (slot %d)", playerName, rm.Cfg.Code, client.Slot)
			continue
		}

		activeRoom.ForwardPacket(client, data)
	}
}
