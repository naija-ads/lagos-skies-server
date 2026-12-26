package netws

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/naija-ads/lagos-skies-server/internal/auth"
	"github.com/naija-ads/lagos-skies-server/internal/replay"
)

const (
	MaxVoicePeersPerRoom = 24
	VoiceMaxFrameBytes   = 16384
	VoiceMaxMsgsPerSec   = 45
)

type voicePeerInfo struct {
	ID        string `json:"id"`
	UserID    string `json:"user_id"`
	Name      string `json:"name"`
	Slot      int    `json:"slot"`
	Team      int    `json:"team"`
	Spectator bool   `json:"spectator"`
	Muted     bool   `json:"muted"`
	Speaking  bool   `json:"speaking"`
	Channel   string `json:"channel"`
}

type voiceClient struct {
	info      voicePeerInfo
	room      string
	sendCh    chan []byte
	doneCh    chan struct{}
	once      sync.Once
	closeConn func()
}

type voiceEviction struct {
	room       string
	peerID     string
	oldClient  *voiceClient
	recipients []*voiceClient
}

func (vc *voiceClient) closeDone() {
	vc.once.Do(func() {
		close(vc.doneCh)
	})
}

func (vc *voiceClient) send(data []byte) bool {
	select {
	case vc.sendCh <- data:
		return true
	case <-vc.doneCh:
		return false
	default:
		return false
	}
}

type roomMatchRec struct {
	MatchID     string `json:"match_id"`
	StartedAtMs int64  `json:"started_at_ms"`
	Active      bool   `json:"active"`
}

type voiceHub struct {
	mu      sync.RWMutex
	rooms   map[string]map[string]*voiceClient
	matches map[string]roomMatchRec
	seq     atomic.Uint64
}

func newVoiceHub() *voiceHub {
	return &voiceHub{
		rooms:   make(map[string]map[string]*voiceClient),
		matches: make(map[string]roomMatchRec),
	}
}

func (h *voiceHub) notifyMatchRecording(roomCode, matchID string, startedAtMs int64, active, finished bool) {
	code := sanitizeRoomCode(roomCode)
	if code == "" {
		return
	}
	h.mu.Lock()
	if active && matchID != "" {
		h.matches[code] = roomMatchRec{
			MatchID:     matchID,
			StartedAtMs: startedAtMs,
			Active:      true,
		}
	} else {
		delete(h.matches, code)
	}
	peers := h.rooms[code]
	recipients := make([]*voiceClient, 0, len(peers))
	for _, p := range peers {
		recipients = append(recipients, p)
	}
	h.mu.Unlock()
	if len(recipients) == 0 {
		return
	}
	payload, err := json.Marshal(map[string]any{
		"type":          "match_recording",
		"match_id":      matchID,
		"started_at_ms": startedAtMs,
		"server_ms":     time.Now().UTC().UnixMilli(),
		"active":        active,
		"finished":      finished,
	})
	if err != nil {
		return
	}
	for _, rec := range recipients {
		rec.send(payload)
	}
}

func (h *voiceHub) currentMatch(roomCode string) (roomMatchRec, bool) {
	code := sanitizeRoomCode(roomCode)
	h.mu.RLock()
	m, ok := h.matches[code]
	h.mu.RUnlock()
	return m, ok
}

func (h *voiceHub) nextID(userID string) string {
	n := h.seq.Add(1)
	if userID == "" {
		return fmt.Sprintf("v-%d", n)
	}
	return fmt.Sprintf("%s-%d", userID, n)
}

func (h *voiceHub) evictUserLocked(userID, exceptPeerID string) []voiceEviction {
	if userID == "" {
		return nil
	}
	var evictions []voiceEviction
	for roomCode, peers := range h.rooms {
		var removed []*voiceClient
		for id, p := range peers {
			if p.info.UserID == userID && id != exceptPeerID {
				removed = append(removed, p)
			}
		}
		if len(removed) == 0 {
			continue
		}
		for _, old := range removed {
			delete(peers, old.info.ID)
		}
		var recipients []*voiceClient
		if len(peers) == 0 {
			delete(h.rooms, roomCode)
		} else {
			recipients = make([]*voiceClient, 0, len(peers))
			for id, p := range peers {
				if id != exceptPeerID {
					recipients = append(recipients, p)
				}
			}
		}
		for _, old := range removed {
			evictions = append(evictions, voiceEviction{
				room:       roomCode,
				peerID:     old.info.ID,
				oldClient:  old,
				recipients: recipients,
			})
		}
	}
	return evictions
}

func (h *voiceHub) evictUser(userID, exceptPeerID string) []voiceEviction {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.evictUserLocked(userID, exceptPeerID)
}

func (h *voiceHub) join(roomCode string, vc *voiceClient) ([]voicePeerInfo, []voiceEviction, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	evictions := h.evictUserLocked(vc.info.UserID, vc.info.ID)
	peers := h.rooms[roomCode]
	if peers == nil {
		peers = make(map[string]*voiceClient)
		h.rooms[roomCode] = peers
	}
	if len(peers) >= MaxVoicePeersPerRoom {
		return nil, evictions, false
	}
	existing := make([]voicePeerInfo, 0, len(peers))
	for _, other := range peers {
		existing = append(existing, other.info)
	}
	peers[vc.info.ID] = vc
	return existing, evictions, true
}

func (h *voiceHub) leave(roomCode, peerID string) []*voiceClient {
	h.mu.Lock()
	defer h.mu.Unlock()
	peers := h.rooms[roomCode]
	if peers == nil {
		return nil
	}
	if _, ok := peers[peerID]; !ok {
		return nil
	}
	delete(peers, peerID)
	if len(peers) == 0 {
		delete(h.rooms, roomCode)
		return nil
	}
	others := make([]*voiceClient, 0, len(peers))
	for _, p := range peers {
		others = append(others, p)
	}
	return others
}

func (h *voiceHub) others(roomCode, excludeID string) []*voiceClient {
	h.mu.RLock()
	defer h.mu.RUnlock()
	peers := h.rooms[roomCode]
	if peers == nil {
		return nil
	}
	out := make([]*voiceClient, 0, len(peers))
	for id, p := range peers {
		if id != excludeID {
			out = append(out, p)
		}
	}
	return out
}

func (h *voiceHub) all(roomCode string) []*voiceClient {
	h.mu.RLock()
	defer h.mu.RUnlock()
	peers := h.rooms[roomCode]
	if peers == nil {
		return nil
	}
	out := make([]*voiceClient, 0, len(peers))
	for _, p := range peers {
		out = append(out, p)
	}
	return out
}

func (h *voiceHub) target(roomCode, targetID string) *voiceClient {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if peers := h.rooms[roomCode]; peers != nil {
		return peers[targetID]
	}
	return nil
}

func (h *voiceHub) updatePeer(roomCode, peerID string, fn func(*voicePeerInfo)) (voicePeerInfo, []*voiceClient, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	peers := h.rooms[roomCode]
	if peers == nil {
		return voicePeerInfo{}, nil, false
	}
	vc, ok := peers[peerID]
	if !ok {
		return voicePeerInfo{}, nil, false
	}
	fn(&vc.info)
	snap := vc.info
	recipients := make([]*voiceClient, 0, len(peers))
	for _, p := range peers {
		recipients = append(recipients, p)
	}
	return snap, recipients, true
}

type voiceInboundMsg struct {
	Type      string          `json:"type"`
	Token     string          `json:"token,omitempty"`
	Room      string          `json:"room,omitempty"`
	Slot      *int            `json:"slot,omitempty"`
	Team      *int            `json:"team,omitempty"`
	Spectator *bool           `json:"spectator,omitempty"`
	Muted     *bool           `json:"muted,omitempty"`
	Speaking  *bool           `json:"speaking,omitempty"`
	Channel   string          `json:"channel,omitempty"`
	To        string          `json:"to,omitempty"`
	Signal    json.RawMessage `json:"signal,omitempty"`
}

func sanitizeVoiceChannel(ch string) string {
	if strings.EqualFold(strings.TrimSpace(ch), "team") {
		return "team"
	}
	return "all"
}

func sanitizeRoomCode(code string) string {
	code = strings.ToUpper(strings.TrimSpace(code))
	if len(code) > 12 {
		code = code[:12]
	}
	var b strings.Builder
	for _, r := range code {
		if (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func (s *Server) notifyVoiceEvictions(evictions []voiceEviction) {
	for _, ev := range evictions {
		if len(ev.recipients) > 0 {
			b, err := json.Marshal(map[string]any{
				"type": "peer_left",
				"id":   ev.peerID,
			})
			if err == nil {
				for _, rec := range ev.recipients {
					rec.send(b)
				}
			}
		}
		if ev.oldClient != nil {
			ev.oldClient.closeDone()
			if ev.oldClient.closeConn != nil {
				go ev.oldClient.closeConn()
			}
		}
	}
}

func (s *Server) evictVoiceUser(userID string) {
	if s.voice == nil || userID == "" {
		return
	}
	evictions := s.voice.evictUser(userID, "")
	s.notifyVoiceEvictions(evictions)
}

// ServeVoiceWS provides lightweight authenticated WebRTC signaling + speaking-state
// relay scoped to a game room (/ws/voice). All voice audio flows peer-to-peer via WebRTC.
func (s *Server) ServeVoiceWS(w http.ResponseWriter, r *http.Request) {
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
		ReadBufferSize:  2048,
		WriteBufferSize: 4096,
		CheckOrigin:     s.checkOrigin,
	}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	conn.SetReadLimit(VoiceMaxFrameBytes)

	vc := &voiceClient{
		sendCh: make(chan []byte, 48),
		doneCh: make(chan struct{}),
		closeConn: func() {
			_ = conn.Close()
		},
	}
	defer vc.closeDone()

	go func() {
		pingTicker := time.NewTicker(PingInterval)
		defer pingTicker.Stop()
		for {
			select {
			case <-vc.doneCh:
				return
			case <-s.lobbyStopCh:
				_ = conn.Close()
				return
			case payload := <-vc.sendCh:
				_ = conn.SetWriteDeadline(time.Now().Add(WriteTimeout))
				if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
					vc.closeDone()
					_ = conn.Close()
					return
				}
				if s.Tracker != nil {
					s.Tracker.AddOut(len(payload))
				}
			case <-pingTicker.C:
				_ = conn.SetWriteDeadline(time.Now().Add(WriteTimeout))
				if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
					vc.closeDone()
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

	sendJSON := func(target *voiceClient, v any) {
		b, err := json.Marshal(v)
		if err != nil {
			return
		}
		target.send(b)
	}

	joined := false
	defer func() {
		if !joined {
			return
		}
		others := s.voice.leave(vc.room, vc.info.ID)
		if len(others) > 0 {
			b, err := json.Marshal(map[string]any{
				"type": "peer_left",
				"id":   vc.info.ID,
			})
			if err == nil {
				for _, o := range others {
					o.send(b)
				}
			}
		}
	}()

	tokens := float64(VoiceMaxMsgsPerSec)
	lastRefill := time.Now()

	for {
		_ = conn.SetReadDeadline(time.Now().Add(ReadTimeout))
		msgType, raw, err := conn.ReadMessage()
		if err != nil {
			return
		}
		if s.Tracker != nil {
			s.Tracker.AddIn(len(raw))
		}
		if msgType != websocket.TextMessage || len(raw) == 0 {
			continue
		}

		now := time.Now()
		tokens += now.Sub(lastRefill).Seconds() * VoiceMaxMsgsPerSec
		lastRefill = now
		if tokens > VoiceMaxMsgsPerSec {
			tokens = VoiceMaxMsgsPerSec
		}
		if tokens < 1.0 {
			continue
		}
		tokens -= 1.0

		var msg voiceInboundMsg
		if err := json.Unmarshal(raw, &msg); err != nil {
			continue
		}

		if !joined {
			if msg.Type != "join" {
				sendJSON(vc, map[string]any{"type": "error", "message": "Send join first"})
				continue
			}
			roomCode := sanitizeRoomCode(msg.Room)
			if len(roomCode) < 3 {
				sendJSON(vc, map[string]any{"type": "error", "message": "Invalid room code"})
				continue
			}
			if strings.TrimSpace(msg.Token) == "" || s.Auth == nil {
				sendJSON(vc, map[string]any{"type": "error", "message": "Sign in with Google for voice chat"})
				continue
			}
			u, aErr := s.Auth.AuthenticateToken(r.Context(), strings.TrimSpace(msg.Token))
			if aErr != nil || u.ID == "" {
				sendJSON(vc, map[string]any{"type": "error", "message": "Session expired"})
				continue
			}
			if auth.NeedsCustomUsername(u.Username) {
				sendJSON(vc, map[string]any{"type": "error", "message": "Set a custom callsign first"})
				continue
			}

			slot := 0
			if msg.Slot != nil {
				slot = *msg.Slot
			}
			team := 0
			if msg.Team != nil {
				team = *msg.Team
			}
			isSpec := false
			if msg.Spectator != nil {
				isSpec = *msg.Spectator
			}
			muted := true
			if msg.Muted != nil {
				muted = *msg.Muted
			}

			vc.room = roomCode
			vc.info = voicePeerInfo{
				ID:        s.voice.nextID(u.ID),
				UserID:    u.ID,
				Name:      u.Username,
				Slot:      slot,
				Team:      team,
				Spectator: isSpec,
				Muted:     muted,
				Speaking:  false,
				Channel:   sanitizeVoiceChannel(msg.Channel),
			}

			existing, evictions, ok := s.voice.join(roomCode, vc)
			s.notifyVoiceEvictions(evictions)
			if !ok {
				sendJSON(vc, map[string]any{"type": "error", "message": "Voice room is full"})
				continue
			}
			joined = true
			log.Printf("[voice] %s joined room %s (%d peers)", vc.info.Name, roomCode, len(existing)+1)

			welcomePayload := map[string]any{
				"type":      "welcome",
				"self_id":   vc.info.ID,
				"self":      vc.info,
				"peers":     existing,
				"server_ms": time.Now().UTC().UnixMilli(),
			}
			if activeMatch, hasMatch := s.voice.currentMatch(roomCode); hasMatch && activeMatch.Active {
				welcomePayload["match_recording"] = activeMatch
			}
			sendJSON(vc, welcomePayload)

			joinEvt, err := json.Marshal(map[string]any{
				"type": "peer_joined",
				"peer": vc.info,
			})
			if err == nil {
				for _, other := range s.voice.others(roomCode, vc.info.ID) {
					other.send(joinEvt)
				}
			}
			continue
		}

		switch msg.Type {
		case "signal":
			if msg.To == "" || len(msg.Signal) == 0 {
				continue
			}
			dest := s.voice.target(vc.room, msg.To)
			if dest == nil || dest == vc {
				continue
			}
			sendJSON(dest, map[string]any{
				"type":   "signal",
				"from":   vc.info.ID,
				"signal": msg.Signal,
			})

		case "state", "meta":
			var prevSpeaking bool
			snap, recipients, ok := s.voice.updatePeer(vc.room, vc.info.ID, func(info *voicePeerInfo) {
				prevSpeaking = info.Speaking
				if msg.Muted != nil {
					info.Muted = *msg.Muted
					if info.Muted {
						info.Speaking = false
					}
				}
				if msg.Speaking != nil {
					info.Speaking = *msg.Speaking && !info.Muted
				}
				if msg.Channel != "" {
					info.Channel = sanitizeVoiceChannel(msg.Channel)
				}
				if msg.Slot != nil {
					info.Slot = *msg.Slot
				}
				if msg.Team != nil {
					info.Team = *msg.Team
				}
				if msg.Spectator != nil {
					info.Spectator = *msg.Spectator
				}
			})
			if !ok {
				continue
			}
			if snap.Speaking != prevSpeaking && s.MM != nil && !snap.Spectator && snap.Slot >= 0 && snap.Slot < 8 {
				s.MM.RecordVoiceState(vc.room, replay.VoiceEvent{
					Slot:     uint8(snap.Slot),
					UserID:   snap.UserID,
					Name:     snap.Name,
					Speaking: snap.Speaking,
					Channel:  snap.Channel,
				})
			}
			b, err := json.Marshal(map[string]any{
				"type": "peer_state",
				"peer": snap,
			})
			if err == nil {
				for _, rec := range recipients {
					rec.send(b)
				}
			}

		case "ping":
			sendJSON(vc, map[string]any{"type": "pong", "server_ms": time.Now().UTC().UnixMilli()})
		}
	}
}
