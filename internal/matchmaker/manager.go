package matchmaker

import (
	"crypto/rand"
	"sort"
	"strings"
	"sync"

	"github.com/naija-ads/lagos-skies-server/internal/d1"
	"github.com/naija-ads/lagos-skies-server/internal/metrics"
	"github.com/naija-ads/lagos-skies-server/internal/protocol"
	"github.com/naija-ads/lagos-skies-server/internal/replay"
	"github.com/naija-ads/lagos-skies-server/internal/room"
	"github.com/naija-ads/lagos-skies-server/internal/sim"
	"github.com/naija-ads/lagos-skies-server/internal/storage"
)

const codeAlphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"

type Manager struct {
	mu         sync.RWMutex
	rooms      map[string]*room.Room
	arena      *sim.Arena
	store      d1.Store
	blobs      storage.BlobStore
	tracker    *metrics.Tracker
	maxRooms   int
	maxPlayers int

	muCb             sync.RWMutex
	onRoomsChanged   func()
	onMatchLifecycle func(room.MatchLifecycleEvent)
}

func NewManager(arena *sim.Arena, store d1.Store, tracker *metrics.Tracker, maxRooms, maxPlayers int) *Manager {
	if maxRooms <= 0 {
		maxRooms = 50
	}
	if maxPlayers <= 0 {
		maxPlayers = 200
	}
	return &Manager{
		rooms:      make(map[string]*room.Room),
		arena:      arena,
		store:      store,
		tracker:    tracker,
		maxRooms:   maxRooms,
		maxPlayers: maxPlayers,
	}
}

func (m *Manager) SetOnRoomsChanged(fn func()) {
	m.muCb.Lock()
	m.onRoomsChanged = fn
	m.muCb.Unlock()
}

func (m *Manager) SetReplayConfig(blobs storage.BlobStore, onLifecycle func(room.MatchLifecycleEvent)) {
	m.muCb.Lock()
	m.blobs = blobs
	m.onMatchLifecycle = onLifecycle
	m.muCb.Unlock()
}

func (m *Manager) attachReplayHooks(r *room.Room) {
	m.muCb.RLock()
	blobs := m.blobs
	cb := m.onMatchLifecycle
	m.muCb.RUnlock()
	if blobs != nil || cb != nil {
		r.SetReplayHooks(blobs, cb)
	}
}

func (m *Manager) RecordVoiceState(roomCode string, ev replay.VoiceEvent) {
	code := strings.ToUpper(strings.TrimSpace(roomCode))
	m.mu.RLock()
	r := m.rooms[code]
	m.mu.RUnlock()
	if r != nil {
		r.RecordVoiceState(ev)
	}
}

func (m *Manager) notifyRoomsChanged() {
	m.muCb.RLock()
	fn := m.onRoomsChanged
	m.muCb.RUnlock()
	if fn != nil {
		fn()
	}
}

func (m *Manager) StopAll() {
	m.mu.Lock()
	list := make([]*room.Room, 0, len(m.rooms))
	for _, r := range m.rooms {
		list = append(list, r)
	}
	m.rooms = make(map[string]*room.Room)
	m.mu.Unlock()
	for _, r := range list {
		r.Stop()
	}
}

func (m *Manager) generateCodeLocked() string {
	var raw [5]byte
	for attempt := 0; attempt < 20; attempt++ {
		_, _ = rand.Read(raw[:])
		var out [5]byte
		for i := range out {
			out[i] = codeAlphabet[int(raw[i])%len(codeAlphabet)]
		}
		code := string(out[:])
		if _, exists := m.rooms[code]; !exists {
			return code
		}
	}
	return "LAG99"
}

func (m *Manager) totalPlayersLocked() int {
	n := 0
	for _, r := range m.rooms {
		n += r.GetInfo().Players
	}
	return n
}

func (m *Manager) updateCounts() {
	m.mu.RLock()
	rooms := len(m.rooms)
	players := m.totalPlayersLocked()
	m.mu.RUnlock()
	if m.tracker != nil {
		m.tracker.SetCounts(rooms, players)
	}
}

func (m *Manager) ListPublicRooms() []room.Info {
	m.mu.RLock()
	out := make([]room.Info, 0, len(m.rooms))
	for _, r := range m.rooms {
		if r.Cfg.IsPrivate {
			continue
		}
		out = append(out, r.GetInfo())
	}
	m.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].Players != out[j].Players {
			return out[i].Players > out[j].Players
		}
		if out[i].Spectators != out[j].Spectators {
			return out[i].Spectators > out[j].Spectators
		}
		return out[i].Code < out[j].Code
	})
	return out
}

func (m *Manager) CreateRoomOnly(cfg room.Config) (room.Info, uint8) {
	cfg.Name = strings.TrimSpace(cfg.Name)
	if len(cfg.Name) > protocol.MaxRoomNameLen {
		cfg.Name = cfg.Name[:protocol.MaxRoomNameLen]
	}
	m.mu.Lock()
	if len(m.rooms) >= m.maxRooms {
		m.mu.Unlock()
		return room.Info{}, protocol.ErrCodeServerBusy
	}
	cfg.Code = m.generateCodeLocked()
	r := room.New(cfg, m.arena, m.store, m.tracker, m.DeleteRoom, m.notifyRoomsChanged)
	m.attachReplayHooks(r)
	m.rooms[cfg.Code] = r
	m.mu.Unlock()
	m.updateCounts()
	if !cfg.IsPrivate {
		m.notifyRoomsChanged()
	}
	return r.GetInfo(), 0
}

func (m *Manager) DeleteRoom(code string) {
	var removedPublic bool
	m.mu.Lock()
	if r, ok := m.rooms[code]; ok {
		removedPublic = !r.Cfg.IsPrivate
		delete(m.rooms, code)
		r.Stop()
	}
	m.mu.Unlock()
	m.updateCounts()
	if removedPublic {
		m.notifyRoomsChanged()
	}
}

// EvictUser removes any stale active, spectator, or post-match session for userID across
// rooms (optionally skipping skipRoomCode, which will evict atomically inside its actor).
func (m *Manager) EvictUser(userID, skipRoomCode string, keep *room.Client) {
	if userID == "" {
		return
	}
	m.mu.RLock()
	targets := make([]*room.Room, 0, len(m.rooms))
	for code, r := range m.rooms {
		if skipRoomCode != "" && code == skipRoomCode {
			continue
		}
		targets = append(targets, r)
	}
	m.mu.RUnlock()
	for _, r := range targets {
		r.EvictUser(userID, keep)
	}
	m.updateCounts()
}

func (m *Manager) Join(msg protocol.JoinRoomMsg, c *room.Client, playerName, userID string) (*room.Room, uint8) {
	c.ConfigureLoadout(msg.WeaponMask, msg.DefaultWpn, msg.Overcharge)
	if userID != "" {
		c.UserID = userID
		skipCode := ""
		if msg.Action == protocol.JoinActionJoinCode || msg.Action == protocol.JoinActionSpectateCode {
			skipCode = strings.ToUpper(strings.TrimSpace(msg.Code))
		}
		m.EvictUser(userID, skipCode, c)
	}
	cleanName := strings.TrimSpace(playerName)
	if cleanName == "" {
		cleanName = "LagosPilot"
	}
	if len(cleanName) > protocol.MaxNameLen {
		cleanName = cleanName[:protocol.MaxNameLen]
	}

	switch msg.Action {
	case protocol.JoinActionJoinCode:
		code := strings.ToUpper(strings.TrimSpace(msg.Code))
		m.mu.RLock()
		r, ok := m.rooms[code]
		total := m.totalPlayersLocked()
		m.mu.RUnlock()
		if !ok {
			return nil, protocol.ErrCodeNotFound
		}
		if total >= m.maxPlayers {
			return nil, protocol.ErrCodeServerBusy
		}
		if errCode := r.TryJoin(c, cleanName, userID); errCode != 0 {
			return nil, errCode
		}
		m.updateCounts()
		return r, 0

	case protocol.JoinActionSpectateCode:
		code := strings.ToUpper(strings.TrimSpace(msg.Code))
		m.mu.RLock()
		r, ok := m.rooms[code]
		m.mu.RUnlock()
		if !ok {
			return nil, protocol.ErrCodeNotFound
		}
		if errCode := r.TrySpectate(c, cleanName, userID); errCode != 0 {
			return nil, errCode
		}
		return r, 0

	case protocol.JoinActionCreate:
		r, errCode := m.createAndJoin(room.Config{
			Name:       strings.TrimSpace(msg.RoomName),
			Mode:       msg.Mode,
			TimeMin:    msg.TimeMin,
			KillLimit:  msg.KillLimit,
			MaxPlayers: msg.MaxPlayers,
			IsPrivate:  msg.IsPrivate,
		}, c, cleanName, userID)
		return r, errCode

	default: // Quick Play: prefer open public room matching mode with most players
		m.mu.RLock()
		var best *room.Room
		bestCount := -1
		total := m.totalPlayersLocked()
		for _, r := range m.rooms {
			if r.Cfg.IsPrivate || r.Cfg.Mode != msg.Mode {
				continue
			}
			inf := r.GetInfo()
			if inf.Players >= inf.MaxPlayers || inf.Phase == "match_over" {
				continue
			}
			if inf.Players > bestCount {
				best = r
				bestCount = inf.Players
			}
		}
		m.mu.RUnlock()
		if total >= m.maxPlayers {
			return nil, protocol.ErrCodeServerBusy
		}
		if best != nil {
			if errCode := best.TryJoin(c, cleanName, userID); errCode == 0 {
				m.updateCounts()
				return best, 0
			}
		}
		r, errCode := m.createAndJoin(room.Config{
			Mode:       msg.Mode,
			TimeMin:    3,
			KillLimit:  0,
			MaxPlayers: 8,
			IsPrivate:  false,
		}, c, cleanName, userID)
		return r, errCode
	}
}

func (m *Manager) createAndJoin(cfg room.Config, c *room.Client, name, userID string) (*room.Room, uint8) {
	m.mu.Lock()
	if len(m.rooms) >= m.maxRooms || m.totalPlayersLocked() >= m.maxPlayers {
		m.mu.Unlock()
		return nil, protocol.ErrCodeServerBusy
	}
	cfg.Code = m.generateCodeLocked()
	r := room.New(cfg, m.arena, m.store, m.tracker, m.DeleteRoom, m.notifyRoomsChanged)
	m.attachReplayHooks(r)
	m.rooms[cfg.Code] = r
	m.mu.Unlock()

	if errCode := r.TryJoin(c, name, userID); errCode != 0 {
		m.DeleteRoom(cfg.Code)
		return nil, errCode
	}
	m.updateCounts()
	if !cfg.IsPrivate {
		m.notifyRoomsChanged()
	}
	return r, 0
}
