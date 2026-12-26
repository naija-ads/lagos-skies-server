package room

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/naija-ads/lagos-skies-server/internal/d1"
	"github.com/naija-ads/lagos-skies-server/internal/metrics"
	"github.com/naija-ads/lagos-skies-server/internal/protocol"
	"github.com/naija-ads/lagos-skies-server/internal/replay"
	"github.com/naija-ads/lagos-skies-server/internal/sim"
	"github.com/naija-ads/lagos-skies-server/internal/storage"
)

// Instant zero-validation relay room actor:
//   - No 60Hz server physics or 20Hz snapshot broadcast loop.
//   - Clients send OpCState ONLY when moving/aiming/changing state (0 B when idle).
//   - Positions, shots, hits, respawns, and crate pickups are relayed immediately on arrival.
//   - Low-overhead 2Hz timer handles countdown, 1Hz clock sync, crate respawns, and empty reap.

const (
	CountdownSec     = float32(3.0)
	HousekeepMS      = 500
	EmptyReapTTL     = 5 * time.Second
	UnjoinedTTL      = 3 * time.Minute
	PostMatchIdleTTL = 3 * time.Minute
)

type postMatchSeat struct {
	Name   string
	UserID string
}

type Config struct {
	Code       string
	Name       string
	Mode       uint8 // 0=FFA, 1=TDM
	TimeMin    uint8 // 2, 3, 5, 8
	KillLimit  uint8 // 0, 15, 25, 40
	MaxPlayers uint8 // 2..8
	IsPrivate  bool
}

type Info struct {
	Code       string `json:"code"`
	Name       string `json:"name"`
	Mode       string `json:"mode"`
	Players    int    `json:"players"`
	MaxPlayers int    `json:"max_players"`
	Spectators int    `json:"spectators"`
	TimeMin    int    `json:"time_min"`
	KillLimit  int    `json:"kill_limit"`
	Phase      string `json:"phase"`
	IsPrivate  bool   `json:"is_private,omitempty"`
}

type Client struct {
	Slot        uint8
	IsSpectator bool
	UserID      string
	SendFn      func(data []byte) bool
	CloseFn     func()
	rttMs       atomic.Int64
	overcharge  bool
	weaponMask  uint8
	defaultWpn  uint8
}

type cmdKind uint8

const (
	cmdJoin cmdKind = iota
	cmdSpectate
	cmdLeave
	cmdPacket
	cmdEvictUser
	cmdVoiceState
)

type roomCmd struct {
	kind       cmdKind
	client     *Client
	name       string
	userID     string
	payload    []byte
	voiceEvent replay.VoiceEvent
	replyErrCh chan uint8
	doneCh     chan struct{}
}

// MatchLifecycleEvent notifies voice/replay subsystems when a room's in-memory match
// starts, finishes normally (dump to R2/D1), or is abandoned (discard memory).
type MatchLifecycleEvent struct {
	RoomCode     string
	MatchID      string
	StartedAtMs  int64
	Active       bool
	Finished     bool
	Participants []string
}

type Room struct {
	Cfg              Config
	Arena            *sim.Arena
	Store            d1.Store
	Blobs            storage.BlobStore
	Tracker          *metrics.Tracker
	OnEmpty          func(code string)
	OnInfoChanged    func()
	OnMatchLifecycle func(ev MatchLifecycleEvent)

	cmds     chan roomCmd
	stopCh   chan struct{}
	stopOnce sync.Once

	players        [8]sim.Player
	clients        [8]*Client
	spectators     map[*Client]struct{}
	postMatch      map[*Client]postMatchSeat
	crates         [sim.MaxCrates]sim.Crate
	housekeepSeq   uint32
	phase          uint8
	timeLeft       float32
	countdown      float32
	teamAScore     uint8
	teamBScore     uint8
	emptySince     time.Time
	postMatchSince time.Time
	everHadClient  bool
	matchStarted   bool
	recorder       *replay.Recorder

	relayBuf []byte

	muInfo sync.RWMutex
	info   Info
}

func New(cfg Config, arena *sim.Arena, store d1.Store, tracker *metrics.Tracker, onEmpty func(code string), onInfoChanged ...func()) *Room {
	if cfg.TimeMin == 0 || cfg.TimeMin > 15 {
		cfg.TimeMin = 3
	}
	if cfg.MaxPlayers < 2 || cfg.MaxPlayers > 8 {
		cfg.MaxPlayers = 8
	}
	if cfg.Name == "" {
		if cfg.Mode == protocol.ModeTDM {
			cfg.Name = "Lagos TDM " + cfg.Code
		} else {
			cfg.Name = "Lagos Arena " + cfg.Code
		}
	}
	var changeCb func()
	if len(onInfoChanged) > 0 {
		changeCb = onInfoChanged[0]
	}
	r := &Room{
		Cfg:           cfg,
		Arena:         arena,
		Store:         store,
		Tracker:       tracker,
		OnEmpty:       onEmpty,
		OnInfoChanged: changeCb,
		cmds:          make(chan roomCmd, 256),
		stopCh:        make(chan struct{}),
		spectators:    make(map[*Client]struct{}),
		postMatch:     make(map[*Client]postMatchSeat),
		phase:         protocol.PhaseWaiting,
		timeLeft:      float32(cfg.TimeMin) * 60.0,
		emptySince:    time.Now(),
		relayBuf:      make([]byte, 0, 256),
	}
	for i := range r.crates {
		r.crates[i] = sim.Crate{HP: sim.CrateMaxHP}
	}
	// Populate initial info snapshot without firing OnInfoChanged before the room
	// is registered in the matchmaker (matchmaker notifies after unlock).
	r.OnInfoChanged = nil
	r.publishInfo()
	r.OnInfoChanged = changeCb
	go r.run()
	return r
}

func (r *Room) Stop() {
	r.stopOnce.Do(func() {
		close(r.stopCh)
	})
}

func (r *Room) GetInfo() Info {
	r.muInfo.RLock()
	inf := r.info
	r.muInfo.RUnlock()
	return inf
}

func (r *Room) TryJoin(c *Client, name, userID string) uint8 {
	reply := make(chan uint8, 1)
	select {
	case r.cmds <- roomCmd{kind: cmdJoin, client: c, name: name, userID: userID, replyErrCh: reply}:
		select {
		case errCode := <-reply:
			return errCode
		case <-time.After(2 * time.Second):
			return protocol.ErrCodeServerBusy
		}
	default:
		return protocol.ErrCodeServerBusy
	}
}

func (r *Room) TrySpectate(c *Client, name, userID string) uint8 {
	reply := make(chan uint8, 1)
	select {
	case r.cmds <- roomCmd{kind: cmdSpectate, client: c, name: name, userID: userID, replyErrCh: reply}:
		select {
		case errCode := <-reply:
			return errCode
		case <-time.After(2 * time.Second):
			return protocol.ErrCodeServerBusy
		}
	default:
		return protocol.ErrCodeServerBusy
	}
}

func (r *Room) Leave(c *Client) {
	select {
	case r.cmds <- roomCmd{kind: cmdLeave, client: c}:
	case <-r.stopCh:
	}
}

// EvictUser synchronously removes any stale active, spectator, or post-match seat belonging
// to userID (other than keep) and closes the old connection so a rejoining player never sees
// their previous instance.
func (r *Room) EvictUser(userID string, keep *Client) {
	if userID == "" {
		return
	}
	done := make(chan struct{})
	select {
	case r.cmds <- roomCmd{kind: cmdEvictUser, client: keep, userID: userID, doneCh: done}:
		select {
		case <-done:
		case <-r.stopCh:
		case <-time.After(1 * time.Second):
		}
	case <-r.stopCh:
	}
}

func (r *Room) ForwardPacket(c *Client, payload []byte) {
	cp := make([]byte, len(payload))
	copy(cp, payload)
	select {
	case r.cmds <- roomCmd{kind: cmdPacket, client: c, payload: cp}:
	default:
	}
}

// RecordVoiceState enqueues a lightweight speaking-state change into the room's
// in-memory replay buffer (non-blocking, zero effect if no match is playing).
func (r *Room) RecordVoiceState(ev replay.VoiceEvent) {
	select {
	case r.cmds <- roomCmd{kind: cmdVoiceState, voiceEvent: ev}:
	default:
	}
}

// SetReplayHooks attaches blob storage and match-lifecycle notifications.
func (r *Room) SetReplayHooks(blobs storage.BlobStore, onLifecycle func(MatchLifecycleEvent)) {
	r.Blobs = blobs
	r.OnMatchLifecycle = onLifecycle
}

func (r *Room) run() {
	ticker := time.NewTicker(HousekeepMS * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-r.stopCh:
			return
		case cmd := <-r.cmds:
			r.handleCmd(cmd)
		case <-ticker.C:
			r.housekeep(float32(HousekeepMS) / 1000.0)
		}
	}
}

func (r *Room) activeCount() int {
	n := 0
	for i := range r.players {
		if r.players[i].Active {
			n++
		}
	}
	return n
}

func (r *Room) teamCounts() (a, b int) {
	for i := range r.players {
		if !r.players[i].Active {
			continue
		}
		if r.players[i].Team == protocol.TeamB {
			b++
		} else {
			a++
		}
	}
	return a, b
}

func (r *Room) publishInfo() {
	modeStr := "ffa"
	if r.Cfg.Mode == protocol.ModeTDM {
		modeStr = "tdm"
	}
	phaseStr := "waiting"
	switch r.phase {
	case protocol.PhaseCountdown:
		phaseStr = "countdown"
	case protocol.PhasePlaying:
		phaseStr = "playing"
	case protocol.PhaseMatchOver:
		phaseStr = "match_over"
	}
	r.muInfo.Lock()
	nextInfo := Info{
		Code:       r.Cfg.Code,
		Name:       r.Cfg.Name,
		Mode:       modeStr,
		Players:    r.activeCount(),
		MaxPlayers: int(r.Cfg.MaxPlayers),
		Spectators: len(r.spectators),
		TimeMin:    int(r.Cfg.TimeMin),
		KillLimit:  int(r.Cfg.KillLimit),
		Phase:      phaseStr,
		IsPrivate:  r.Cfg.IsPrivate,
	}
	changed := r.info != nextInfo
	r.info = nextInfo
	r.muInfo.Unlock()
	if changed && r.OnInfoChanged != nil && !r.Cfg.IsPrivate {
		r.OnInfoChanged()
	}
}

func (r *Room) resetForNextMatch() {
	r.phase = protocol.PhaseWaiting
	r.matchStarted = false
	r.timeLeft = float32(r.Cfg.TimeMin) * 60.0
	r.countdown = 0
	r.teamAScore = 0
	r.teamBScore = 0
	for i := range r.crates {
		r.crates[i] = sim.Crate{HP: sim.CrateMaxHP}
	}
}

func (r *Room) evictUserLocked(userID string, keep *Client) {
	if userID == "" {
		return
	}
	var evicted []*Client
	for i := range r.players {
		if r.players[i].Active && r.players[i].UserID == userID && r.clients[i] != nil && r.clients[i] != keep {
			evicted = append(evicted, r.clients[i])
		}
	}
	for sc := range r.spectators {
		if sc != nil && sc != keep && sc.UserID == userID {
			evicted = append(evicted, sc)
		}
	}
	for pc, seat := range r.postMatch {
		if pc != nil && pc != keep && (seat.UserID == userID || pc.UserID == userID) {
			evicted = append(evicted, pc)
		}
	}
	for _, old := range evicted {
		r.removeClient(old)
		if old.CloseFn != nil {
			go old.CloseFn()
		}
	}
}

func (r *Room) admitActivePlayer(c *Client, name, userID string) uint8 {
	if userID != "" {
		c.UserID = userID
		r.evictUserLocked(userID, c)
	}
	if r.phase == protocol.PhaseMatchOver {
		r.resetForNextMatch()
	}
	slot := -1
	for i := 0; i < int(r.Cfg.MaxPlayers); i++ {
		if !r.players[i].Active {
			slot = i
			break
		}
	}
	if slot < 0 {
		return protocol.ErrCodeRoomFull
	}
	r.emptySince = time.Time{}
	r.postMatchSince = time.Time{}
	r.everHadClient = true
	team := protocol.TeamA
	if r.Cfg.Mode == protocol.ModeTDM {
		ta, tb := r.teamCounts()
		if tb < ta {
			team = protocol.TeamB
		}
	}
	sp := r.Arena.Spawns[slot%len(r.Arena.Spawns)]
	maxFuel := float32(100.0)
	if c.overcharge {
		maxFuel = 160.0
	}
	defWpn := c.defaultWpn
	if defWpn > 5 || (c.weaponMask&(1<<defWpn)) == 0 {
		defWpn = 0
	}
	spec := sim.Weapons[defWpn]
	r.players[slot] = sim.Player{
		Active:     true,
		Slot:       uint8(slot),
		Team:       team,
		Name:       name,
		UserID:     userID,
		X:          sp.X,
		Y:          sp.Y,
		HP:         sim.PlayerMaxHP,
		MaxHP:      sim.PlayerMaxHP,
		Fuel:       maxFuel,
		MaxFuel:    maxFuel,
		WeaponIdx:  defWpn,
		WeaponMask: c.weaponMask | 0x01,
		Ammo:       spec.MagSize,
		MaxAmmo:    spec.MagSize,
	}
	c.Slot = uint8(slot)
	c.IsSpectator = false
	r.clients[slot] = c

	r.sendRoomJoined(c)
	r.relayBuf = protocol.AppendPlayerJoin(r.relayBuf, uint8(slot), team, defWpn, sp.X, sp.Y, name)
	if r.recorder != nil && r.phase == protocol.PhasePlaying {
		r.recorder.RecordPlayerJoin(time.Now(), replay.PlayerSnapshot{
			Slot:   uint8(slot),
			UserID: userID,
			Name:   name,
			Team:   team,
			Wpn:    defWpn,
			X:      sp.X,
			Y:      sp.Y,
		}, r.relayBuf)
	}
	r.broadcastExcept(uint8(slot), r.relayBuf)

	r.evaluatePhaseTransition()
	r.publishInfo()
	return 0
}

func (r *Room) handleCmd(cmd roomCmd) {
	switch cmd.kind {
	case cmdJoin:
		cmd.replyErrCh <- r.admitActivePlayer(cmd.client, cmd.name, cmd.userID)

	case cmdSpectate:
		if cmd.userID != "" {
			cmd.client.UserID = cmd.userID
			r.evictUserLocked(cmd.userID, cmd.client)
		}
		if len(r.spectators) >= protocol.MaxSpectatorsPerRoom {
			cmd.replyErrCh <- protocol.ErrCodeSpectatorsFull
			return
		}
		r.emptySince = time.Time{}
		r.everHadClient = true
		cmd.client.Slot = protocol.SlotSpectator
		cmd.client.IsSpectator = true
		r.spectators[cmd.client] = struct{}{}
		r.sendRoomJoined(cmd.client)
		r.publishInfo()
		cmd.replyErrCh <- 0

	case cmdLeave:
		r.removeClient(cmd.client)

	case cmdPacket:
		r.handlePacket(cmd.client, cmd.payload)

	case cmdEvictUser:
		r.evictUserLocked(cmd.userID, cmd.client)
		if cmd.doneCh != nil {
			close(cmd.doneCh)
		}

	case cmdVoiceState:
		if r.recorder != nil && r.phase == protocol.PhasePlaying {
			r.recorder.RecordVoiceState(time.Now(), cmd.voiceEvent)
		}
	}
}

func (r *Room) removeClient(c *Client) {
	if c == nil {
		return
	}
	if _, ok := r.postMatch[c]; ok {
		delete(r.postMatch, c)
		if r.activeCount() == 0 && len(r.spectators) == 0 && len(r.postMatch) == 0 {
			r.emptySince = time.Now()
		}
		r.publishInfo()
		return
	}
	if c.IsSpectator {
		if _, ok := r.spectators[c]; !ok {
			return
		}
		delete(r.spectators, c)
		if r.activeCount() == 0 && len(r.spectators) == 0 {
			if len(r.postMatch) == 0 {
				r.emptySince = time.Now()
			} else if r.postMatchSince.IsZero() {
				r.postMatchSince = time.Now()
			}
		}
		r.publishInfo()
		return
	}
	slot := int(c.Slot)
	if slot < 0 || slot >= 8 || r.clients[slot] != c {
		return
	}
	leaving := r.players[slot]
	if r.Store != nil && r.matchStarted && leaving.UserID != "" && (leaving.Kills > 0 || leaving.Deaths > 0) {
		go func(uid string, kills, deaths int) {
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			defer cancel()
			_ = r.Store.AddOnlineLeaveStats(ctx, uid, kills, deaths)
		}(leaving.UserID, leaving.Kills, leaving.Deaths)
	}
	r.clients[slot] = nil
	r.players[slot] = sim.Player{}
	r.relayBuf = protocol.AppendPlayerLeave(r.relayBuf, uint8(slot))
	if r.recorder != nil && r.phase == protocol.PhasePlaying {
		r.recorder.RecordGamePacket(time.Now(), r.relayBuf)
	}
	r.broadcastAll(r.relayBuf)

	if r.activeCount() == 0 {
		if len(r.spectators) == 0 {
			if len(r.postMatch) == 0 {
				r.emptySince = time.Now()
			} else if r.postMatchSince.IsZero() {
				r.postMatchSince = time.Now()
			}
		}
		if r.recorder != nil {
			abandonedID := r.recorder.MatchID()
			r.recorder = nil
			if r.OnMatchLifecycle != nil {
				go r.OnMatchLifecycle(MatchLifecycleEvent{
					RoomCode: r.Cfg.Code,
					MatchID:  abandonedID,
					Active:   false,
					Finished: false,
				})
			}
		}
		r.phase = protocol.PhaseWaiting
		r.matchStarted = false
		r.relayBuf = protocol.AppendPhaseChange(r.relayBuf, r.phase, 0)
		r.broadcastAll(r.relayBuf)
	} else {
		r.evaluatePhaseTransition()
	}
	r.publishInfo()
}

func (r *Room) evaluatePhaseTransition() {
	if r.phase == protocol.PhaseWaiting {
		if r.readyToStart() {
			r.phase = protocol.PhaseCountdown
			r.countdown = CountdownSec
			r.relayBuf = protocol.AppendPhaseChange(r.relayBuf, r.phase, uint16(r.countdown*10))
			r.broadcastAll(r.relayBuf)
			r.publishInfo()
		}
	} else if r.phase == protocol.PhaseCountdown {
		if !r.readyToStart() {
			r.phase = protocol.PhaseWaiting
			r.countdown = 0
			r.relayBuf = protocol.AppendPhaseChange(r.relayBuf, r.phase, 0)
			r.broadcastAll(r.relayBuf)
			r.publishInfo()
		}
	}
}

func (r *Room) readyToStart() bool {
	if r.Cfg.Mode == protocol.ModeTDM {
		ta, tb := r.teamCounts()
		return ta >= 1 && tb >= 1
	}
	return r.activeCount() >= 2
}

func (r *Room) startMatch() {
	r.phase = protocol.PhasePlaying
	r.matchStarted = true
	r.timeLeft = float32(r.Cfg.TimeMin) * 60.0
	r.teamAScore = 0
	r.teamBScore = 0
	for i := range r.crates {
		r.crates[i] = sim.Crate{HP: sim.CrateMaxHP}
		r.relayBuf = protocol.AppendCrate(r.relayBuf, uint8(i), protocol.CrateIntact, sim.CrateMaxHP)
		r.broadcastAll(r.relayBuf)
	}
	initialPlayers := make([]replay.PlayerSnapshot, 0, 8)
	for i := range r.players {
		p := &r.players[i]
		if !p.Active {
			continue
		}
		sp := r.Arena.Spawns[i%len(r.Arena.Spawns)]
		p.X, p.Y = sp.X, sp.Y
		p.HP = p.MaxHP
		p.Fuel = p.MaxFuel
		p.IsDead = false
		p.Kills = 0
		p.Deaths = 0
		initialPlayers = append(initialPlayers, replay.PlayerSnapshot{
			Slot:   uint8(i),
			UserID: p.UserID,
			Name:   p.Name,
			Team:   p.Team,
			Wpn:    p.WeaponIdx,
			X:      sp.X,
			Y:      sp.Y,
		})
		r.relayBuf = protocol.AppendRespawn(r.relayBuf, uint8(i), sp.X, sp.Y, p.WeaponIdx, uint8(p.HP), uint8(p.Fuel))
		r.broadcastAll(r.relayBuf)
	}

	modeStr := "ffa"
	if r.Cfg.Mode == protocol.ModeTDM {
		modeStr = "tdm"
	}
	matchID := uuid.NewString()
	now := time.Now().UTC()
	r.recorder = replay.NewRecorder(matchID, r.Cfg.Code, r.Cfg.Name, modeStr, r.Cfg.TimeMin, r.Cfg.KillLimit, now, initialPlayers)
	if r.OnMatchLifecycle != nil {
		go r.OnMatchLifecycle(MatchLifecycleEvent{
			RoomCode:    r.Cfg.Code,
			MatchID:     matchID,
			StartedAtMs: r.recorder.StartedAtMs(),
			Active:      true,
			Finished:    false,
		})
	}

	r.relayBuf = protocol.AppendPhaseChange(r.relayBuf, r.phase, 0)
	r.broadcastAll(r.relayBuf)
	r.publishInfo()
}

func (r *Room) handlePacket(c *Client, b []byte) {
	if c == nil || len(b) == 0 {
		return
	}
	// Players on the post-match screen only rejoin the arena when they explicitly
	// send OpCPlayAgain, so idle/leaving players never appear as ghosts in the next match.
	if pm, ok := r.postMatch[c]; ok {
		switch b[0] {
		case protocol.OpCPing:
			if len(b) == 5 {
				cmsec := binary.LittleEndian.Uint32(b[1:5])
				r.relayBuf = protocol.AppendPong(r.relayBuf, cmsec, 0)
				r.sendTo(c, r.relayBuf)
			}
		case protocol.OpCPlayAgain:
			if len(b) == 4 {
				c.overcharge = b[1] != 0
				c.weaponMask = b[2] | 0x01
				c.defaultWpn = b[3]
				delete(r.postMatch, c)
				if errCode := r.admitActivePlayer(c, pm.Name, pm.UserID); errCode != 0 {
					r.postMatch[c] = pm
					r.relayBuf = protocol.AppendError(r.relayBuf, errCode, "Room is full — you can still spectate")
					r.sendTo(c, r.relayBuf)
				}
			}
		}
		return
	}
	// Spectators are read-only observers: answer pings & OpCPlayAgain (refresh roster),
	// ignore all gameplay/combat frames.
	if c.IsSpectator {
		switch b[0] {
		case protocol.OpCPing:
			if len(b) == 5 {
				cmsec := binary.LittleEndian.Uint32(b[1:5])
				r.relayBuf = protocol.AppendPong(r.relayBuf, cmsec, 0)
				r.sendTo(c, r.relayBuf)
			}
		case protocol.OpCPlayAgain:
			if len(b) == 4 {
				if r.phase == protocol.PhaseMatchOver {
					r.resetForNextMatch()
					r.publishInfo()
				}
				r.sendRoomJoined(c)
			}
		}
		return
	}
	slot := int(c.Slot)
	if slot < 0 || slot >= 8 || r.clients[slot] != c {
		return
	}
	p := &r.players[slot]
	switch b[0] {
	case protocol.OpCState:
		msg, ok := protocol.DecodeState(b)
		if !ok {
			return
		}
		// Cache latest coords/vitals for late joiners & match state, relay IMMEDIATELY to all others
		p.X, p.Y = msg.X, msg.Y
		p.VX, p.VY = msg.VX, msg.VY
		p.AimRad = msg.Aim
		p.HP = int(msg.HP)
		p.WeaponIdx = msg.State & protocol.StateWpnMask
		r.relayBuf = protocol.AppendPlayerState(r.relayBuf, uint8(slot), b)
		if r.recorder != nil && r.phase == protocol.PhasePlaying {
			r.recorder.RecordGamePacket(time.Now(), r.relayBuf)
		}
		r.broadcastExcept(uint8(slot), r.relayBuf)

	case protocol.OpCShot:
		if len(b) != 10 {
			return
		}
		// Zero-validation instant bullet event relay to all other players
		r.relayBuf = protocol.AppendShotRelay(r.relayBuf, uint8(slot), b)
		if r.recorder != nil && r.phase == protocol.PhasePlaying {
			r.recorder.RecordGamePacket(time.Now(), r.relayBuf)
		}
		r.broadcastExcept(uint8(slot), r.relayBuf)

	case protocol.OpCHit:
		// Trusted client-reported hit: [op, victimSlot, dmg, kbX(i8), kbY(i8), flags]
		if len(b) != 6 || r.phase != protocol.PhasePlaying {
			return
		}
		vicSlot := int(b[1])
		if vicSlot < 0 || vicSlot >= 8 || vicSlot == slot {
			return
		}
		v := &r.players[vicSlot]
		if !v.Active || v.IsDead {
			return
		}
		if r.Cfg.Mode == protocol.ModeTDM && v.Team == p.Team {
			return
		}
		dmg := int(b[2])
		v.HP -= dmg
		if v.HP < 0 {
			v.HP = 0
		}
		isKill := v.HP <= 0
		now := time.Now()
		r.relayBuf = protocol.AppendHit(r.relayBuf, uint8(slot), uint8(vicSlot), b[2], uint8(v.HP), int8(b[3]), int8(b[4]), isKill)
		if r.recorder != nil {
			r.recorder.RecordGamePacket(now, r.relayBuf)
		}
		r.broadcastAll(r.relayBuf)
		if isKill {
			v.IsDead = true
			v.Deaths++
			p.Kills++
			if r.Cfg.Mode == protocol.ModeTDM {
				if p.Team == protocol.TeamA {
					r.teamAScore++
				} else {
					r.teamBScore++
				}
			}
			r.relayBuf = protocol.AppendDeath(r.relayBuf, uint8(vicSlot), uint8(slot), uint16(sim.RespawnWaitSec*10), uint8(p.Kills), uint8(v.Deaths), r.teamAScore, r.teamBScore)
			if r.recorder != nil {
				r.recorder.RecordGamePacket(now, r.relayBuf)
			}
			r.broadcastAll(r.relayBuf)
			if r.Cfg.KillLimit > 0 {
				if r.Cfg.Mode == protocol.ModeTDM {
					if r.teamAScore >= r.Cfg.KillLimit || r.teamBScore >= r.Cfg.KillLimit {
						r.finishMatch()
					}
				} else if uint8(p.Kills) >= r.Cfg.KillLimit {
					r.finishMatch()
				}
			}
		}

	case protocol.OpCCrate:
		// Trusted crate break/pickup: [op, crateIdx, state (1=broken+pickup, 2=claimed/gone)]
		if len(b) != 3 {
			return
		}
		ci := int(b[1])
		if ci < 0 || ci >= sim.MaxCrates {
			return
		}
		st := b[2]
		cr := &r.crates[ci]
		if st == protocol.CrateBrokenPickup {
			cr.Broken = true
			cr.PickupActive = true
			cr.HP = 0
			cr.RespawnTimer = sim.CrateRespawn
		} else if st == protocol.CrateBrokenEmpty {
			if !cr.Broken {
				cr.RespawnTimer = sim.CrateRespawn
			}
			cr.Broken = true
			cr.PickupActive = false
			cr.HP = 0
		} else {
			return
		}
		r.relayBuf = protocol.AppendCrate(r.relayBuf, uint8(ci), st, 0)
		if r.recorder != nil && r.phase == protocol.PhasePlaying {
			r.recorder.RecordGamePacket(time.Now(), r.relayBuf)
		}
		r.broadcastExcept(uint8(slot), r.relayBuf)

	case protocol.OpCRespawn:
		// Client respawned locally: [op, x(u16), y(u16), wpn, hp, fuel]
		if len(b) != 8 {
			return
		}
		p.X = protocol.DequantizePos(binary.LittleEndian.Uint16(b[1:3]))
		p.Y = protocol.DequantizePos(binary.LittleEndian.Uint16(b[3:5]))
		p.WeaponIdx = b[5] & protocol.StateWpnMask
		p.HP = int(b[6])
		if p.HP <= 0 {
			p.HP = sim.PlayerMaxHP
		}
		p.IsDead = false
		r.relayBuf = protocol.AppendRespawnRelay(r.relayBuf, uint8(slot), b)
		if r.recorder != nil && r.phase == protocol.PhasePlaying {
			r.recorder.RecordGamePacket(time.Now(), r.relayBuf)
		}
		r.broadcastExcept(uint8(slot), r.relayBuf)

	case protocol.OpCPing:
		if len(b) == 5 {
			cmsec := binary.LittleEndian.Uint32(b[1:5])
			r.relayBuf = protocol.AppendPong(r.relayBuf, cmsec, 0)
			r.sendTo(c, r.relayBuf)
		}

	case protocol.OpCSwitchTeam:
		if len(b) == 2 && r.Cfg.Mode == protocol.ModeTDM {
			target := b[1]
			if target != protocol.TeamA && target != protocol.TeamB || p.Team == target {
				return
			}
			ta, tb := r.teamCounts()
			allowed := r.phase == protocol.PhaseWaiting || r.phase == protocol.PhaseCountdown
			if !allowed && ((target == protocol.TeamA && ta < tb) || (target == protocol.TeamB && tb < ta)) {
				allowed = true
			}
			if allowed {
				p.Team = target
				r.evaluatePhaseTransition()
			}
		}

	case protocol.OpCPlayAgain:
		// Already admitted into the active match (e.g. duplicate click); re-sync snapshot cleanly.
		if len(b) == 4 {
			r.sendRoomJoined(c)
		}
	}
}

func (r *Room) housekeep(dt float32) {
	r.housekeepSeq++
	if r.activeCount() == 0 {
		if len(r.spectators) == 0 {
			if len(r.postMatch) == 0 && !r.emptySince.IsZero() {
				ttl := EmptyReapTTL
				if !r.everHadClient {
					ttl = UnjoinedTTL
				}
				if time.Since(r.emptySince) > ttl {
					if r.OnEmpty != nil {
						r.OnEmpty(r.Cfg.Code)
					}
					r.Stop()
				}
			} else if len(r.postMatch) > 0 && !r.postMatchSince.IsZero() && time.Since(r.postMatchSince) > PostMatchIdleTTL {
				if r.OnEmpty != nil {
					r.OnEmpty(r.Cfg.Code)
				}
				r.Stop()
			}
		}
		return
	}

	if r.phase == protocol.PhaseCountdown {
		r.countdown -= dt
		if r.countdown <= 0 {
			r.startMatch()
			return
		}
		r.relayBuf = protocol.AppendClock(r.relayBuf, uint16(r.countdown*10), r.phase, r.teamAScore, r.teamBScore)
		r.broadcastAll(r.relayBuf)
		return
	}

	if r.phase == protocol.PhasePlaying {
		r.timeLeft -= dt
		if r.timeLeft <= 0 {
			r.timeLeft = 0
			r.finishMatch()
			return
		}
		// Crate respawns
		for ci := range r.crates {
			cr := &r.crates[ci]
			if !cr.Broken {
				continue
			}
			cr.RespawnTimer -= dt
			if cr.RespawnTimer <= 0 {
				cr.Broken = false
				cr.PickupActive = false
				cr.HP = sim.CrateMaxHP
				r.relayBuf = protocol.AppendCrate(r.relayBuf, uint8(ci), protocol.CrateIntact, sim.CrateMaxHP)
				if r.recorder != nil {
					r.recorder.RecordGamePacket(time.Now(), r.relayBuf)
				}
				r.broadcastAll(r.relayBuf)
			}
		}
		// Send tiny 6-byte clock sync once per second (1 Hz)
		if r.housekeepSeq%2 == 0 {
			r.relayBuf = protocol.AppendClock(r.relayBuf, uint16(r.timeLeft*10), r.phase, r.teamAScore, r.teamBScore)
			if r.recorder != nil {
				r.recorder.RecordGamePacket(time.Now(), r.relayBuf)
			}
			r.broadcastAll(r.relayBuf)
		}
	}
}

func (r *Room) finishMatch() {
	if r.phase == protocol.PhaseMatchOver {
		return
	}
	r.phase = protocol.PhaseMatchOver
	winnerTeam := protocol.TeamFFA
	winnerName := "Draw"
	topKills := -1

	if r.Cfg.Mode == protocol.ModeTDM {
		if r.teamAScore > r.teamBScore {
			winnerTeam = protocol.TeamA
			winnerName = "Team A"
		} else if r.teamBScore > r.teamAScore {
			winnerTeam = protocol.TeamB
			winnerName = "Team B"
		} else {
			winnerTeam = protocol.TeamDrw
			winnerName = "Draw"
		}
	} else {
		for i := range r.players {
			if r.players[i].Active && r.players[i].Kills > topKills {
				topKills = r.players[i].Kills
				winnerName = r.players[i].Name
			}
		}
	}

	r.relayBuf = r.relayBuf[:0]
	r.relayBuf = append(r.relayBuf, protocol.OpSMatchOver, winnerTeam, r.teamAScore, r.teamBScore, 0)
	countIdx := 4
	var cnt uint8
	summary := d1.MatchSummary{
		RoomCode:    r.Cfg.Code,
		RoomName:    r.Cfg.Name,
		Mode:        "ffa",
		WinnerName:  winnerName,
		DurationSec: int(r.Cfg.TimeMin) * 60,
	}
	if r.Cfg.Mode == protocol.ModeTDM {
		summary.Mode = "tdm"
	}
	finalSnapshots := make([]replay.PlayerSnapshot, 0, 8)
	for i := range r.players {
		p := &r.players[i]
		if !p.Active {
			continue
		}
		r.relayBuf = append(r.relayBuf, p.Slot, p.Team, uint8(p.Kills), uint8(p.Deaths))
		cnt++
		won := false
		if r.Cfg.Mode == protocol.ModeTDM {
			won = p.Team == winnerTeam
		} else {
			won = p.Kills == topKills && topKills > 0
		}
		summary.Players = append(summary.Players, d1.PlayerMatchStat{
			UserID: p.UserID,
			Kills:  p.Kills,
			Deaths: p.Deaths,
			Won:    won,
		})
		finalSnapshots = append(finalSnapshots, replay.PlayerSnapshot{
			Slot:   p.Slot,
			UserID: p.UserID,
			Name:   p.Name,
			Team:   p.Team,
			Wpn:    p.WeaponIdx,
			X:      p.X,
			Y:      p.Y,
			Kills:  p.Kills,
			Deaths: p.Deaths,
			Won:    won,
		})
	}
	summary.PlayerCount = int(cnt)
	r.relayBuf[countIdx] = cnt
	matchOverPkt := append([]byte(nil), r.relayBuf...)

	// Detach in-memory replay recorder BEFORE clearing active seats so we dump once asynchronously.
	rec := r.recorder
	r.recorder = nil

	// Collect recipients BEFORE clearing active seats, then publish room state BEFORE
	// delivering OpSMatchOver so any immediate lobby/room check sees phase="match_over" & players=0.
	recipients := make([]*Client, 0, len(r.spectators)+8)
	for i := range r.players {
		if r.players[i].Active {
			c := r.clients[i]
			if c != nil {
				recipients = append(recipients, c)
				r.postMatch[c] = postMatchSeat{
					Name:   r.players[i].Name,
					UserID: r.players[i].UserID,
				}
			}
			r.clients[i] = nil
			r.players[i] = sim.Player{}
		}
	}
	for sc := range r.spectators {
		if sc != nil {
			recipients = append(recipients, sc)
		}
	}
	wasStarted := r.matchStarted
	r.matchStarted = false
	r.teamAScore = 0
	r.teamBScore = 0
	r.timeLeft = float32(r.Cfg.TimeMin) * 60.0
	r.countdown = 0
	for i := range r.crates {
		r.crates[i] = sim.Crate{HP: sim.CrateMaxHP}
	}
	if len(r.postMatch) > 0 {
		r.postMatchSince = time.Now()
	} else if len(r.spectators) == 0 {
		r.emptySince = time.Now()
	}
	r.publishInfo()

	for _, c := range recipients {
		if c.SendFn != nil && c.SendFn(matchOverPkt) && r.Tracker != nil {
			r.Tracker.AddOut(len(matchOverPkt))
		}
	}

	if wasStarted {
		endNow := time.Now().UTC()
		if rec != nil {
			rec.RecordGamePacket(endNow, matchOverPkt)
			res, err := rec.Finalize(endNow, finalSnapshots)
			if err == nil {
				summary.ID = res.MatchID
				summary.StartedAt = time.UnixMilli(rec.StartedAtMs()).UTC().Format(time.RFC3339)
				if res.DurationMs >= 1000 {
					summary.DurationSec = res.DurationMs / 1000
				}
				if pJSON, mErr := json.Marshal(res.Participants); mErr == nil {
					summary.PlayersJSON = string(pJSON)
				}
				if hJSON, mErr := json.Marshal(res.Highlights); mErr == nil {
					summary.HighlightsJSON = string(hJSON)
				}
				participantIDs := make([]string, 0, len(res.Participants))
				for _, pt := range res.Participants {
					if pt.UserID != "" {
						participantIDs = append(participantIDs, pt.UserID)
					}
				}
				if r.OnMatchLifecycle != nil {
					go r.OnMatchLifecycle(MatchLifecycleEvent{
						RoomCode:     r.Cfg.Code,
						MatchID:      res.MatchID,
						StartedAtMs:  rec.StartedAtMs(),
						Active:       false,
						Finished:     true,
						Participants: participantIDs,
					})
				}
				blobs := r.Blobs
				store := r.Store
				go func(s d1.MatchSummary, gz []byte) {
					ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
					defer cancel()
					if blobs != nil && len(gz) > 0 {
						key := "replays/" + s.ID + "/replay.lsr.gz"
						if pErr := blobs.Put(ctx, key, "application/gzip", gz); pErr != nil {
							log.Printf("[replay] upload %s failed: %v", key, pErr)
						} else {
							s.ReplayKey = key
							s.ReplayBytes = len(gz)
							log.Printf("[replay] dumped %s (%d B gzipped, %d players)", key, len(gz), s.PlayerCount)
						}
					}
					if store != nil {
						if rErr := store.RecordMatch(ctx, s); rErr != nil {
							log.Printf("[replay] record match %s failed: %v", s.ID, rErr)
						}
					}
				}(summary, res.Gzipped)
				return
			}
		}
		if r.Store != nil {
			go func(s d1.MatchSummary) {
				ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
				defer cancel()
				_ = r.Store.RecordMatch(ctx, s)
			}(summary)
		}
	}
}

func (r *Room) sendRoomJoined(c *Client) {
	var crateMask uint8
	for i := range r.crates {
		if r.crates[i].Broken {
			crateMask |= 1 << i
		}
	}
	timeTenths := uint16(r.timeLeft * 10.0)
	if r.phase == protocol.PhaseCountdown {
		timeTenths = uint16(r.countdown * 10.0)
	}
	priv := uint8(0)
	if r.Cfg.IsPrivate {
		priv = 1
	}
	mySlot := c.Slot
	myTeam := protocol.TeamSpectator
	if !c.IsSpectator && int(c.Slot) < len(r.players) {
		myTeam = r.players[c.Slot].Team
	}
	buf := make([]byte, 0, 256)
	buf = append(buf, protocol.OpSRoomJoined, mySlot, myTeam, r.Cfg.Mode, r.phase)
	buf = binary.LittleEndian.AppendUint16(buf, timeTenths)
	buf = append(buf, r.Cfg.KillLimit, r.Cfg.MaxPlayers, priv, r.teamAScore, r.teamBScore, crateMask)
	buf = protocol.AppendString(buf, r.Cfg.Code, protocol.MaxCodeLen)
	buf = protocol.AppendString(buf, r.Cfg.Name, protocol.MaxRoomNameLen)
	countIdx := len(buf)
	buf = append(buf, 0)
	var cnt uint8
	for i := range r.players {
		p := &r.players[i]
		if !p.Active {
			continue
		}
		dead := uint8(0)
		if p.IsDead {
			dead = 1
		}
		buf = append(buf, p.Slot, p.Team, p.WeaponIdx, uint8(p.Kills), uint8(p.Deaths), dead)
		buf = binary.LittleEndian.AppendUint16(buf, protocol.QuantizePos(p.X))
		buf = binary.LittleEndian.AppendUint16(buf, protocol.QuantizePos(p.Y))
		buf = protocol.AppendString(buf, p.Name, protocol.MaxNameLen)
		cnt++
	}
	buf[countIdx] = cnt
	r.sendTo(c, buf)
}

func (r *Room) sendTo(c *Client, data []byte) {
	if c == nil || c.SendFn == nil {
		return
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	if c.SendFn(cp) && r.Tracker != nil {
		r.Tracker.AddOut(len(cp))
	}
}

func (r *Room) broadcastAll(data []byte) {
	// Copy ONCE into an immutable slice shared read-only across all recipients (zero per-client copies)
	cp := make([]byte, len(data))
	copy(cp, data)
	for i := range r.clients {
		c := r.clients[i]
		if c != nil && c.SendFn != nil && c.SendFn(cp) && r.Tracker != nil {
			r.Tracker.AddOut(len(cp))
		}
	}
	for sc := range r.spectators {
		if sc != nil && sc.SendFn != nil && sc.SendFn(cp) && r.Tracker != nil {
			r.Tracker.AddOut(len(cp))
		}
	}
}

func (r *Room) broadcastExcept(excludeSlot uint8, data []byte) {
	cp := make([]byte, len(data))
	copy(cp, data)
	for i := range r.clients {
		c := r.clients[i]
		if uint8(i) != excludeSlot && c != nil && c.SendFn != nil && c.SendFn(cp) && r.Tracker != nil {
			r.Tracker.AddOut(len(cp))
		}
	}
	for sc := range r.spectators {
		if sc != nil && sc.SendFn != nil && sc.SendFn(cp) && r.Tracker != nil {
			r.Tracker.AddOut(len(cp))
		}
	}
}

func (c *Client) SetRTTMs(ms int64) {
	c.rttMs.Store(ms)
}

func (c *Client) ConfigureLoadout(mask, defWpn uint8, overcharge bool) {
	c.weaponMask = mask | 0x01
	c.defaultWpn = defWpn
	c.overcharge = overcharge
}
