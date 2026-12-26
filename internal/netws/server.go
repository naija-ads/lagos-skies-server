package netws

import (
	"encoding/binary"
	"encoding/json"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/naija-ads/lagos-skies-server/internal/auth"
	"github.com/naija-ads/lagos-skies-server/internal/d1"
	"github.com/naija-ads/lagos-skies-server/internal/matchmaker"
	"github.com/naija-ads/lagos-skies-server/internal/metrics"
	"github.com/naija-ads/lagos-skies-server/internal/protocol"
	"github.com/naija-ads/lagos-skies-server/internal/room"
	"github.com/naija-ads/lagos-skies-server/internal/storage"
)

const (
	MaxConnsPerIP = 24
	MaxPktsPerSec = 75
	PingInterval  = 10 * time.Second
	ReadTimeout   = 25 * time.Second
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

type lobbySub struct {
	ch chan []byte
}

type Server struct {
	MM             *matchmaker.Manager
	Auth           *auth.Handler
	Store          d1.Store
	Blobs          storage.BlobStore
	AdminToken     string
	Tracker        *metrics.Tracker
	AllowedOrigins []string

	muIP   sync.Mutex
	ipConn map[string]int

	muLobby      sync.Mutex
	lobbySubs    map[*lobbySub]struct{}
	lobbyTrigger chan struct{}
	lobbyStopCh  chan struct{}
	lobbyStop    sync.Once

	voice *voiceHub

	muFinished     sync.Mutex
	recentFinished map[string]finishedMatchAuth
}

func NewServer(mm *matchmaker.Manager, authHandler *auth.Handler, tracker *metrics.Tracker, allowedOrigins []string) *Server {
	s := &Server{
		MM:             mm,
		Auth:           authHandler,
		Tracker:        tracker,
		AllowedOrigins: allowedOrigins,
		ipConn:         make(map[string]int),
		lobbySubs:      make(map[*lobbySub]struct{}),
		lobbyTrigger:   make(chan struct{}, 1),
		lobbyStopCh:    make(chan struct{}),
		voice:          newVoiceHub(),
		recentFinished: make(map[string]finishedMatchAuth),
	}
	if mm != nil {
		mm.SetOnRoomsChanged(s.NotifyLobbyRoomsChanged)
	}
	go s.runLobbyBroadcaster()
	return s
}

func (s *Server) ConfigureReplays(store d1.Store, blobs storage.BlobStore, adminToken string) {
	s.Store = store
	s.Blobs = blobs
	s.AdminToken = strings.TrimSpace(adminToken)
	if s.MM != nil {
		s.MM.SetReplayConfig(blobs, s.HandleMatchLifecycle)
	}
}

func (s *Server) Close() {
	s.lobbyStop.Do(func() {
		close(s.lobbyStopCh)
	})
}

func (s *Server) NotifyLobbyRoomsChanged() {
	select {
	case s.lobbyTrigger <- struct{}{}:
	default:
	}
}

func (s *Server) encodeRoomsPayload() []byte {
	rooms := []room.Info{}
	if s.MM != nil {
		rooms = s.MM.ListPublicRooms()
	}
	b, err := json.Marshal(map[string]any{
		"type":  "rooms",
		"rooms": rooms,
	})
	if err != nil {
		return []byte(`{"type":"rooms","rooms":[]}`)
	}
	return b
}

func (s *Server) runLobbyBroadcaster() {
	for {
		select {
		case <-s.lobbyStopCh:
			return
		case <-s.lobbyTrigger:
			// Coalesce burst updates (e.g. rapid join + countdown) into a single broadcast
			timer := time.NewTimer(120 * time.Millisecond)
			select {
			case <-s.lobbyStopCh:
				timer.Stop()
				return
			case <-timer.C:
			}
			// Drain any trigger queued during the coalesce window
			select {
			case <-s.lobbyTrigger:
			default:
			}
			payload := s.encodeRoomsPayload()
			s.muLobby.Lock()
			for sub := range s.lobbySubs {
				select {
				case sub.ch <- payload:
				default:
					// Replace stale queued snapshot with the latest one
					select {
					case <-sub.ch:
					default:
					}
					select {
					case sub.ch <- payload:
					default:
					}
				}
			}
			s.muLobby.Unlock()
		}
	}
}

// HandleRooms serves GET /api/v1/rooms (list public rooms) and POST /api/v1/rooms
// (create a room and return its shareable code without immediately joining it).
func (s *Server) HandleRooms(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch r.Method {
	case http.MethodGet:
		_ = json.NewEncoder(w).Encode(map[string]any{"rooms": s.MM.ListPublicRooms()})
		return

	case http.MethodPost:
		authHdr := r.Header.Get("Authorization")
		token := ""
		if strings.HasPrefix(strings.ToLower(authHdr), "bearer ") {
			token = strings.TrimSpace(authHdr[7:])
		}
		if token == "" || s.Auth == nil {
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "Sign in with Google to create a room"})
			return
		}
		u, err := s.Auth.AuthenticateToken(r.Context(), token)
		if err != nil || u.ID == "" {
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "Session expired. Sign in with Google again."})
			return
		}
		if auth.NeedsCustomUsername(u.Username) {
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "Set a unique custom callsign before creating a room"})
			return
		}
		var req struct {
			Name       string `json:"name"`
			RoomName   string `json:"room_name"`
			Mode       any    `json:"mode"`
			TimeMin    int    `json:"time_min"`
			KillLimit  int    `json:"kill_limit"`
			MaxPlayers int    `json:"max_players"`
			IsPrivate  bool   `json:"is_private"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "Invalid room request"})
			return
		}
		mode := protocol.ModeFFA
		switch v := req.Mode.(type) {
		case float64:
			if int(v) == int(protocol.ModeTDM) {
				mode = protocol.ModeTDM
			}
		case string:
			if strings.EqualFold(strings.TrimSpace(v), "tdm") || strings.TrimSpace(v) == "1" {
				mode = protocol.ModeTDM
			}
		}
		name := strings.TrimSpace(req.Name)
		if name == "" {
			name = strings.TrimSpace(req.RoomName)
		}
		timeMin := req.TimeMin
		if timeMin < 1 || timeMin > 15 {
			timeMin = 3
		}
		killLimit := req.KillLimit
		if killLimit < 0 || killLimit > 100 {
			killLimit = 0
		}
		maxP := req.MaxPlayers
		if maxP < 2 || maxP > 8 {
			maxP = 8
		}
		info, errCode := s.MM.CreateRoomOnly(room.Config{
			Name:       name,
			Mode:       mode,
			TimeMin:    uint8(timeMin),
			KillLimit:  uint8(killLimit),
			MaxPlayers: uint8(maxP),
			IsPrivate:  req.IsPrivate,
		})
		if errCode != 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "Server is busy, try again"})
			return
		}
		log.Printf("[rooms] %s created room %s (mode=%s private=%v)", u.Username, info.Code, info.Mode, info.IsPrivate)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"room":       info,
			"code":       info.Code,
			"is_private": info.IsPrivate,
		})
		return

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "method not allowed"})
	}
}

// ServeLobbyWS streams real-time public room list updates over WebSocket (/ws/lobby)
// so players never have to press Refresh to see new or updated rooms.
func (s *Server) ServeLobbyWS(w http.ResponseWriter, r *http.Request) {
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
		ReadBufferSize:  512,
		WriteBufferSize: 2048,
		CheckOrigin:     s.checkOrigin,
	}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	conn.SetReadLimit(512)

	sub := &lobbySub{ch: make(chan []byte, 4)}
	s.muLobby.Lock()
	s.lobbySubs[sub] = struct{}{}
	s.muLobby.Unlock()
	defer func() {
		s.muLobby.Lock()
		delete(s.lobbySubs, sub)
		s.muLobby.Unlock()
	}()

	// Push initial snapshot immediately upon connect
	sub.ch <- s.encodeRoomsPayload()

	doneCh := make(chan struct{})
	var closeOnce sync.Once
	closeDone := func() { closeOnce.Do(func() { close(doneCh) }) }
	defer closeDone()

	go func() {
		pingTicker := time.NewTicker(PingInterval)
		defer pingTicker.Stop()
		for {
			select {
			case <-doneCh:
				return
			case <-s.lobbyStopCh:
				_ = conn.Close()
				return
			case payload := <-sub.ch:
				_ = conn.SetWriteDeadline(time.Now().Add(WriteTimeout))
				if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
					closeDone()
					_ = conn.Close()
					return
				}
				if s.Tracker != nil {
					s.Tracker.AddOut(len(payload))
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

	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(ReadTimeout))
		return nil
	})
	for {
		_ = conn.SetReadDeadline(time.Now().Add(ReadTimeout))
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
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
		pingTicker := time.NewTicker(PingInterval)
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

	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(ReadTimeout))
		return nil
	})

	var activeRoom *room.Room
	client := &room.Client{
		SendFn: sendFn,
		CloseFn: func() {
			closeDone()
			_ = conn.Close()
		},
	}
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
			client.UserID = userID
			s.evictVoiceUser(userID)
			rm, errCode := s.MM.Join(msg, client, playerName, userID)
			if errCode != 0 {
				reason := "Could not join room"
				switch errCode {
				case protocol.ErrCodeNotFound:
					reason = "Room code not found"
				case protocol.ErrCodeRoomFull:
					reason = "Room is full — you can still spectate"
				case protocol.ErrCodeSpectatorsFull:
					reason = "Spectator seats are full"
				case protocol.ErrCodeServerBusy:
					reason = "Server is busy, try again"
				}
				sendErr(errCode, reason)
				continue
			}
			activeRoom = rm
			if client.IsSpectator {
				log.Printf("[ws] %s spectating room %s", playerName, rm.Cfg.Code)
			} else {
				log.Printf("[ws] %s joined room %s (slot %d)", playerName, rm.Cfg.Code, client.Slot)
			}
			continue
		}

		activeRoom.ForwardPacket(client, data)
	}
}
