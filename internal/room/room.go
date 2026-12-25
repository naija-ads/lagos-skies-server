package room

import (
	"context"
	"encoding/binary"
	"math"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/naija-ads/lagos-skies-server/internal/d1"
	"github.com/naija-ads/lagos-skies-server/internal/metrics"
	"github.com/naija-ads/lagos-skies-server/internal/protocol"
	"github.com/naija-ads/lagos-skies-server/internal/sim"
)

const (
	SimHZ          = 60
	SimDT  float32 = 1.0 / float32(SimHZ)
	SnapEveryTicks = 3 // 20 Hz active
	DownSnapTicks  = 4 // 15 Hz downshifted under bandwidth pressure
	WaitSnapTicks  = 12 // 5 Hz waiting room
	AOIRadiusSq    = float32(1100.0 * 1100.0)
	CountdownSec   = float32(3.0)
)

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
	TimeMin    int    `json:"time_min"`
	KillLimit  int    `json:"kill_limit"`
	Phase      string `json:"phase"`
}

// Client is a connected player inside a room actor.
type Client struct {
	Slot         uint8
	SendFn       func(data []byte) bool // copies or queues binary frame
	lastInputSeq uint16
	lastSent     [8]protocol.SnapState
	rttMs        atomic.Int64
	overcharge   bool
	weaponMask   uint8
	defaultWpn   uint8
}

type cmdKind uint8

const (
	cmdJoin cmdKind = iota
	cmdLeave
	cmdPacket
)

type roomCmd struct {
	kind       cmdKind
	client     *Client
	name       string
	userID     string
	payload    []byte
	replyErrCh chan uint8
}

// Room owns all mutable game state on a single lock-free goroutine.
type Room struct {
	Cfg      Config
	Arena    *sim.Arena
	Store    d1.Store
	Tracker  *metrics.Tracker
	OnEmpty  func(code string)

	cmds     chan roomCmd
	stopCh   chan struct{}
	stopOnce sync.Once

	players      [8]sim.Player
	clients      [8]*Client
	bullets      [sim.MaxBullets]sim.Bullet
	crates       [sim.MaxCrates]sim.Crate
	rewind       sim.RewindBuffer
	tick         uint16
	snapSeq      uint32
	phase        uint8
	timeLeft     float32
	countdown    float32
	teamAScore   uint8
	teamBScore   uint8
	emptySince   time.Time
	rng          *rand.Rand
	matchStarted bool

	// Zero-allocation reusable broadcast buffers
	snapBuf  []byte
	eventBuf []byte

	// Atomic summary for /api/v1/rooms without locking the actor
	muInfo sync.RWMutex
	info   Info
}

func New(cfg Config, arena *sim.Arena, store d1.Store, tracker *metrics.Tracker, onEmpty func(code string)) *Room {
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
	r := &Room{
		Cfg:      cfg,
		Arena:    arena,
		Store:    store,
		Tracker:  tracker,
		OnEmpty:  onEmpty,
		cmds:     make(chan roomCmd, 128),
		stopCh:   make(chan struct{}),
		phase:    protocol.PhaseWaiting,
		timeLeft: float32(cfg.TimeMin) * 60.0,
		rng:      rand.New(rand.NewSource(time.Now().UnixNano())),
		snapBuf:  make([]byte, 0, 512),
		eventBuf: make([]byte, 0, 256),
	}
	for i := range r.crates {
		r.crates[i] = sim.Crate{HP: sim.CrateMaxHP}
	}
	r.publishInfo()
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

func (r *Room) Leave(c *Client) {
	select {
	case r.cmds <- roomCmd{kind: cmdLeave, client: c}:
	case <-r.stopCh:
	}
}

func (r *Room) ForwardPacket(c *Client, payload []byte) {
	cp := make([]byte, len(payload))
	copy(cp, payload)
	select {
	case r.cmds <- roomCmd{kind: cmdPacket, client: c, payload: cp}:
	default:
		// Drop gracefully under extreme flood; never block WS read pump
	}
}

func (r *Room) run() {
	ticker := time.NewTicker(time.Second / SimHZ)
	defer ticker.Stop()

	for {
		select {
		case <-r.stopCh:
			return
		case cmd := <-r.cmds:
			r.handleCmd(cmd)
		case <-ticker.C:
			// Drain queued commands first for minimal input latency
			for drained := 0; drained < 64; drained++ {
				select {
				case cmd := <-r.cmds:
					r.handleCmd(cmd)
				default:
					drained = 64
				}
			}
			r.step()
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
	r.info = Info{
		Code:       r.Cfg.Code,
		Name:       r.Cfg.Name,
		Mode:       modeStr,
		Players:    r.activeCount(),
		MaxPlayers: int(r.Cfg.MaxPlayers),
		TimeMin:    int(r.Cfg.TimeMin),
		KillLimit:  int(r.Cfg.KillLimit),
		Phase:      phaseStr,
	}
	r.muInfo.Unlock()
}

func (r *Room) handleCmd(cmd roomCmd) {
	switch cmd.kind {
	case cmdJoin:
		slot := -1
		for i := 0; i < int(r.Cfg.MaxPlayers); i++ {
			if !r.players[i].Active {
				slot = i
				break
			}
		}
		if slot < 0 {
			cmd.replyErrCh <- protocol.ErrCodeRoomFull
			return
		}
		r.emptySince = time.Time{}
		team := protocol.TeamA
		if r.Cfg.Mode == protocol.ModeTDM {
			ta, tb := r.teamCounts()
			if tb < ta {
				team = protocol.TeamB
			}
		}
		sp := r.Arena.Spawns[slot%len(r.Arena.Spawns)]
		maxFuel := float32(100.0)
		if cmd.client.overcharge {
			maxFuel = 160.0
		}
		defWpn := cmd.client.defaultWpn
		if defWpn > 5 || (cmd.client.weaponMask&(1<<defWpn)) == 0 {
			defWpn = 0
		}
		spec := sim.Weapons[defWpn]
		r.players[slot] = sim.Player{
			Active:     true,
			Slot:       uint8(slot),
			Team:       team,
			Name:       cmd.name,
			UserID:     cmd.userID,
			X:          sp.X,
			Y:          sp.Y,
			HP:         sim.PlayerMaxHP,
			MaxHP:      sim.PlayerMaxHP,
			Fuel:       maxFuel,
			MaxFuel:    maxFuel,
			WeaponIdx:  defWpn,
			WeaponMask: cmd.client.weaponMask | 0x01,
			Ammo:       spec.MagSize,
			MaxAmmo:    spec.MagSize,
		}
		cmd.client.Slot = uint8(slot)
		for i := range cmd.client.lastSent {
			cmd.client.lastSent[i] = protocol.SnapState{}
		}
		r.clients[slot] = cmd.client

		// Send S_ROOM_JOINED to newcomer
		r.sendRoomJoined(cmd.client)
		// Broadcast S_PLAYER_JOIN to others
		r.eventBuf = protocol.AppendPlayerJoin(r.eventBuf, uint8(slot), team, defWpn, sp.X, sp.Y, cmd.name)
		r.broadcastExcept(uint8(slot), r.eventBuf)

		r.evaluatePhaseTransition()
		r.publishInfo()
		cmd.replyErrCh <- 0

	case cmdLeave:
		r.removeClient(cmd.client)

	case cmdPacket:
		r.handlePacket(cmd.client, cmd.payload)
	}
}

func (r *Room) removeClient(c *Client) {
	slot := int(c.Slot)
	if slot < 0 || slot >= 8 || r.clients[slot] != c {
		return
	}
	r.clients[slot] = nil
	r.players[slot] = sim.Player{}
	r.eventBuf = protocol.AppendPlayerLeave(r.eventBuf, uint8(slot))
	r.broadcastAll(r.eventBuf)

	if r.activeCount() == 0 {
		r.emptySince = time.Now()
		r.phase = protocol.PhaseWaiting
		r.matchStarted = false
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
			r.eventBuf = protocol.AppendPhaseChange(r.eventBuf, r.phase, uint16(r.countdown*10))
			r.broadcastAll(r.eventBuf)
			r.publishInfo()
		}
	} else if r.phase == protocol.PhaseCountdown {
		if !r.readyToStart() {
			r.phase = protocol.PhaseWaiting
			r.countdown = 0
			r.eventBuf = protocol.AppendPhaseChange(r.eventBuf, r.phase, 0)
			r.broadcastAll(r.eventBuf)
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
	for i := range r.bullets {
		r.bullets[i].Active = false
	}
	for i := range r.crates {
		r.crates[i] = sim.Crate{HP: sim.CrateMaxHP}
		r.eventBuf = protocol.AppendCrate(r.eventBuf, uint8(i), protocol.CrateIntact, sim.CrateMaxHP)
		r.broadcastAll(r.eventBuf)
	}
	for i := range r.players {
		p := &r.players[i]
		if !p.Active {
			continue
		}
		sp := r.Arena.Spawns[i%len(r.Arena.Spawns)]
		p.X, p.Y = sp.X, sp.Y
		p.VX, p.VY = 0, 0
		p.HP = p.MaxHP
		p.Fuel = p.MaxFuel
		p.IsDead = false
		p.RespawnTimer = 0
		p.Kills = 0
		p.Deaths = 0
		p.Overheated = false
		p.IsReloading = false
		p.Ammo = p.MaxAmmo
		r.eventBuf = protocol.AppendRespawn(r.eventBuf, uint8(i), sp.X, sp.Y, p.WeaponIdx, uint8(p.HP), uint8(p.Fuel))
		r.broadcastAll(r.eventBuf)
	}
	r.eventBuf = protocol.AppendPhaseChange(r.eventBuf, r.phase, 0)
	r.broadcastAll(r.eventBuf)
	r.publishInfo()
}

func (r *Room) handlePacket(c *Client, b []byte) {
	slot := int(c.Slot)
	if slot < 0 || slot >= 8 || r.clients[slot] != c || len(b) == 0 {
		return
	}
	p := &r.players[slot]
	switch b[0] {
	case protocol.OpCInput:
		msg, ok := protocol.DecodeInput(b)
		if !ok {
			return
		}
		c.lastInputSeq = msg.Seq
		p.LastMoveX = msg.MoveX
		p.LastJet = msg.Jet
		p.AimRad = msg.AimRad
		p.WantFire = msg.Fire
		p.WantReload = msg.Reload
		p.AdPaused = msg.AdPaused
		p.SwitchWeapon(msg.WeaponIdx)

	case protocol.OpCPing:
		if len(b) == 5 {
			cmsec := binary.LittleEndian.Uint32(b[1:5])
			r.eventBuf = protocol.AppendPong(r.eventBuf, cmsec, r.tick)
			r.sendTo(c, r.eventBuf)
		}

	case protocol.OpCRespawnNow:
		if p.IsDead && r.phase == protocol.PhasePlaying {
			r.respawnPlayer(p)
		}

	case protocol.OpCSwitchTeam:
		if len(b) == 2 && r.Cfg.Mode == protocol.ModeTDM {
			target := b[1]
			if target != protocol.TeamA && target != protocol.TeamB {
				return
			}
			if p.Team == target {
				return
			}
			ta, tb := r.teamCounts()
			allowed := r.phase == protocol.PhaseWaiting || r.phase == protocol.PhaseCountdown
			if !allowed {
				if (target == protocol.TeamA && ta < tb) || (target == protocol.TeamB && tb < ta) {
					allowed = true
				}
			}
			if allowed {
				p.Team = target
				r.evaluatePhaseTransition()
			}
		}

	case protocol.OpCPlayAgain:
		if len(b) == 4 && r.phase == protocol.PhaseMatchOver {
			c.overcharge = b[1] != 0
			c.weaponMask = b[2] | 0x01
			c.defaultWpn = b[3]
			p.WeaponMask = c.weaponMask
			if c.overcharge {
				p.MaxFuel = 160
			} else {
				p.MaxFuel = 100
			}
			p.SwitchWeapon(c.defaultWpn)
			r.phase = protocol.PhaseWaiting
			r.evaluatePhaseTransition()
			r.publishInfo()
		}
	}
}

func (r *Room) step() {
	r.tick++
	if r.activeCount() == 0 {
		if !r.emptySince.IsZero() && time.Since(r.emptySince) > 5*time.Second {
			if r.OnEmpty != nil {
				r.OnEmpty(r.Cfg.Code)
			}
			r.Stop()
		}
		return
	}

	if r.phase == protocol.PhaseCountdown {
		r.countdown -= SimDT
		if r.countdown <= 0 {
			r.startMatch()
		}
	} else if r.phase == protocol.PhasePlaying {
		r.timeLeft -= SimDT
		if r.timeLeft <= 0 {
			r.timeLeft = 0
			r.finishMatch()
		}
	}

	// Step players (allow flying/shooting warmup during WAITING/COUNTDOWN too!)
	if r.phase != protocol.PhaseMatchOver {
		for i := range r.players {
			p := &r.players[i]
			if !p.Active {
				continue
			}
			if p.IsDead {
				p.RespawnTimer -= SimDT
				if p.RespawnTimer <= 0 && !p.AdPaused {
					r.respawnPlayer(p)
				}
				continue
			}
			if p.WantReload && !p.IsReloading && p.Ammo < p.MaxAmmo {
				p.IsReloading = true
				p.ReloadTimer = sim.ReloadTime
			}
			p.StepPhysics(r.Arena, SimDT)
			if p.WantFire && p.FireTimer <= 0 && !p.IsReloading && !p.AdPaused {
				r.fireWeapon(p)
			}
		}

		// Record rewind history for lag compensation
		r.rewind.Record(&r.players)

		// Step bullets, crates & pickups
		r.stepBullets()
		r.stepCratesAndPickups()
	}

	// Snapshot cadence
	snapEvery := SnapEveryTicks
	if r.phase == protocol.PhaseWaiting {
		snapEvery = WaitSnapTicks
	} else if r.Tracker != nil && r.Tracker.IsDownshifted() {
		snapEvery = DownSnapTicks
	}
	if int(r.tick)%snapEvery == 0 {
		r.snapSeq++
		fullSync := (r.snapSeq % 40) == 0 // keyframe refresh every ~2s
		r.broadcastSnapshots(fullSync)
	}
}

func (r *Room) fireWeapon(p *sim.Player) {
	if p.Ammo <= 0 {
		if !p.IsReloading {
			p.IsReloading = true
			p.ReloadTimer = sim.ReloadTime
		}
		return
	}
	spec := sim.Weapons[p.WeaponIdx]
	p.Ammo--
	p.FireTimer = spec.Cooldown

	mx := p.X + float32(math.Cos(float64(p.AimRad)))*spec.MuzzleX
	my := p.Y + 10.0 + float32(math.Sin(float64(p.AimRad)))*spec.MuzzleX
	seed := uint16(r.rng.Intn(65535))

	for k := 0; k < spec.Pellets; k++ {
		off := sim.SpreadOffset(seed, k, spec.Spread)
		ang := p.AimRad + off
		r.spawnBullet(mx, my, ang, spec.Speed, spec.Damage, p.Slot, p.Team)
	}

	r.eventBuf = protocol.AppendShot(r.eventBuf, p.Slot, p.WeaponIdx, mx, my, p.AimRad, seed)
	r.broadcastAll(r.eventBuf)
}

func (r *Room) spawnBullet(x, y, ang, speed float32, dmg int, shooter, team uint8) {
	for i := range r.bullets {
		if !r.bullets[i].Active {
			r.bullets[i] = sim.Bullet{
				Active:  true,
				X:       x,
				Y:       y,
				VX:      float32(math.Cos(float64(ang))) * speed,
				VY:      float32(math.Sin(float64(ang))) * speed,
				Dmg:     dmg,
				Age:     0,
				Life:    1.5,
				Shooter: shooter,
				Team:    team,
			}
			return
		}
	}
}

func (r *Room) stepBullets() {
	for i := range r.bullets {
		b := &r.bullets[i]
		if !b.Active {
			continue
		}
		x0, y0 := b.X, b.Y
		x1, y1 := x0+b.VX*SimDT, y0+b.VY*SimDT
		b.Age += SimDT

		if sim.SweepWall(r.Arena, x0, y0, x1, y1) || b.Age >= b.Life {
			b.Active = false
			continue
		}

		// Lag compensation ticks for shooter (capped at 150ms = 9 ticks @ 60Hz)
		rewindTicks := 0
		if sc := r.clients[b.Shooter]; sc != nil {
			halfRTT := sc.rttMs.Load() / 2
			if halfRTT > 150 {
				halfRTT = 150
			}
			rewindTicks = int(halfRTT / 16)
			if rewindTicks > sim.RewindDepth-1 {
				rewindTicks = sim.RewindDepth - 1
			}
		}

		hit := false
		// Check players (friendly fire OFF in TDM)
		for j := range r.players {
			v := &r.players[j]
			if !v.Active || v.IsDead || v.AdPaused || uint8(j) == b.Shooter {
				continue
			}
			if r.Cfg.Mode == protocol.ModeTDM && v.Team == b.Team {
				continue
			}
			vx, vy := v.X, v.Y
			if rewindTicks > 0 {
				if histPos, ok := r.rewind.PosAt(j, rewindTicks); ok {
					vx, vy = histPos.X, histPos.Y
				}
			}
			if sim.DistSqPointToSegment(vx, vy, x0, y0, x1, y1) <= sim.HitRadiusSq {
				r.applyHit(b, v)
				hit = true
				break
			}
		}
		if hit {
			b.Active = false
			continue
		}

		// Check destructible Zobo crates
		for ci := range r.crates {
			cr := &r.crates[ci]
			if cr.Broken {
				continue
			}
			cp := r.Arena.Crates[ci]
			if sim.DistSqPointToSegment(cp.X, cp.Y, x0, y0, x1, y1) <= sim.CrateRadSq {
				cr.HP -= b.Dmg
				if cr.HP <= 0 {
					cr.HP = 0
					cr.Broken = true
					cr.PickupActive = true
					cr.RespawnTimer = sim.CrateRespawn
					r.eventBuf = protocol.AppendCrate(r.eventBuf, uint8(ci), protocol.CrateBrokenPickup, 0)
					r.broadcastAll(r.eventBuf)
				}
				b.Active = false
				break
			}
		}

		b.X, b.Y = x1, y1
	}
}

func (r *Room) applyHit(b *sim.Bullet, v *sim.Player) {
	if r.phase != protocol.PhasePlaying {
		// Warmup mode: knockback sparks only, no deaths
		return
	}
	v.HP -= b.Dmg
	if v.HP < 0 {
		v.HP = 0
	}
	invLen := float32(1.0 / math.Max(1.0, math.Sqrt(float64(b.VX*b.VX+b.VY*b.VY))))
	kbX := b.VX * invLen * 195.0
	kbY := b.VY * invLen * 195.0
	v.VX += kbX
	v.VY += kbY

	isKill := v.HP <= 0
	r.eventBuf = protocol.AppendHit(r.eventBuf, b.Shooter, v.Slot, uint8(b.Dmg), uint8(v.HP), kbX, kbY, isKill)
	r.broadcastAll(r.eventBuf)

	if isKill {
		v.IsDead = true
		v.RespawnTimer = sim.RespawnWaitSec
		v.Deaths++
		v.Boosting = false
		k := &r.players[b.Shooter]
		var kKills uint8
		if k.Active && b.Shooter != v.Slot {
			k.Kills++
			kKills = uint8(k.Kills)
			if r.Cfg.Mode == protocol.ModeTDM {
				if k.Team == protocol.TeamA {
					r.teamAScore++
				} else {
					r.teamBScore++
				}
			}
		}
		r.eventBuf = protocol.AppendDeath(r.eventBuf, v.Slot, b.Shooter, uint16(sim.RespawnWaitSec*10), kKills, uint8(v.Deaths), r.teamAScore, r.teamBScore)
		r.broadcastAll(r.eventBuf)

		// Check kill limit
		if r.Cfg.KillLimit > 0 {
			if r.Cfg.Mode == protocol.ModeTDM {
				if r.teamAScore >= r.Cfg.KillLimit || r.teamBScore >= r.Cfg.KillLimit {
					r.finishMatch()
				}
			} else if kKills >= r.Cfg.KillLimit {
				r.finishMatch()
			}
		}
	}
}

func (r *Room) stepCratesAndPickups() {
	for ci := range r.crates {
		cr := &r.crates[ci]
		if !cr.Broken {
			continue
		}
		if cr.PickupActive {
			cp := r.Arena.Crates[ci]
			for pi := range r.players {
				p := &r.players[pi]
				if !p.Active || p.IsDead || p.HP >= p.MaxHP {
					continue
				}
				dx, dy := p.X-cp.X, p.Y-cp.Y
				if dx*dx+dy*dy <= sim.PickupRadSq {
					cr.PickupActive = false
					p.HP += sim.PickupHeal
					if p.HP > p.MaxHP {
						p.HP = p.MaxHP
					}
					r.eventBuf = protocol.AppendCrate(r.eventBuf, uint8(ci), protocol.CrateBrokenEmpty, 0)
					r.broadcastAll(r.eventBuf)
					r.eventBuf = protocol.AppendHeal(r.eventBuf, p.Slot, sim.PickupHeal, uint8(p.HP))
					r.broadcastAll(r.eventBuf)
					break
				}
			}
		}
		cr.RespawnTimer -= SimDT
		if cr.RespawnTimer <= 0 {
			cr.Broken = false
			cr.PickupActive = false
			cr.HP = sim.CrateMaxHP
			r.eventBuf = protocol.AppendCrate(r.eventBuf, uint8(ci), protocol.CrateIntact, sim.CrateMaxHP)
			r.broadcastAll(r.eventBuf)
		}
	}
}

func (r *Room) respawnPlayer(p *sim.Player) {
	best := r.Arena.Spawns[0]
	bestScore := float32(-1)
	for _, sp := range r.Arena.Spawns {
		minDist := float32(999999)
		for j := range r.players {
			o := &r.players[j]
			if !o.Active || o.IsDead || uint8(j) == p.Slot {
				continue
			}
			dx, dy := sp.X-o.X, sp.Y-o.Y
			d := float32(math.Sqrt(float64(dx*dx + dy*dy)))
			if d < minDist {
				minDist = d
			}
		}
		score := minDist + r.rng.Float32()*48.0
		if score > bestScore {
			bestScore = score
			best = sp
		}
	}
	p.X, p.Y = best.X, best.Y
	p.VX, p.VY = 0, 0
	p.HP = p.MaxHP
	p.Fuel = p.MaxFuel
	p.Ammo = p.MaxAmmo
	p.IsReloading = false
	p.IsDead = false
	p.Overheated = false
	p.Boosting = false
	p.JetSpool = 0
	p.AdPaused = false
	p.RespawnTimer = 0
	r.eventBuf = protocol.AppendRespawn(r.eventBuf, p.Slot, p.X, p.Y, p.WeaponIdx, uint8(p.HP), uint8(p.Fuel))
	r.broadcastAll(r.eventBuf)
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

	r.eventBuf = r.eventBuf[:0]
	r.eventBuf = append(r.eventBuf, protocol.OpSMatchOver, winnerTeam, r.teamAScore, r.teamBScore, 0)
	countIdx := 4
	var cnt uint8
	summary := d1.MatchSummary{
		RoomCode:    r.Cfg.Code,
		Mode:        "ffa",
		WinnerName:  winnerName,
		DurationSec: int(r.Cfg.TimeMin) * 60,
	}
	if r.Cfg.Mode == protocol.ModeTDM {
		summary.Mode = "tdm"
	}
	for i := range r.players {
		p := &r.players[i]
		if !p.Active {
			continue
		}
		r.eventBuf = append(r.eventBuf, p.Slot, p.Team, uint8(p.Kills), uint8(p.Deaths))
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
	}
	summary.PlayerCount = int(cnt)
	r.eventBuf[countIdx] = cnt
	r.broadcastAll(r.eventBuf)
	r.publishInfo()

	// Async D1 flush — NEVER blocks the room goroutine!
	if r.Store != nil && r.matchStarted {
		go func(s d1.MatchSummary) {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			_ = r.Store.RecordMatch(ctx, s)
		}(summary)
	}
}

func (r *Room) packSnapState(p *sim.Player) protocol.SnapState {
	var st uint8 = p.WeaponIdx & protocol.StateWpnMask
	if p.IsDead {
		st |= protocol.StateDead
	}
	if p.Boosting {
		st |= protocol.StateBoosting
	}
	if p.IsReloading {
		st |= protocol.StateReloading
	}
	if p.Overheated {
		st |= protocol.StateOverheat
	}
	if p.Team == protocol.TeamB {
		st |= protocol.StateTeamBit
	}
	fuelPct := uint8(0)
	if p.MaxFuel > 0 {
		fuelPct = uint8((p.Fuel / p.MaxFuel) * 100.0)
	}
	return protocol.SnapState{
		PosX:  protocol.QuantizePos(p.X),
		PosY:  protocol.QuantizePos(p.Y),
		VelX:  protocol.QuantizeVel(p.VX),
		VelY:  protocol.QuantizeVel(p.VY),
		Aim:   protocol.QuantizeAim(p.AimRad),
		HP:    uint8(p.HP),
		Fuel:  fuelPct,
		State: st,
	}
}

func (r *Room) BuildSnapshotFor(dst []byte, c *Client, full bool) []byte {
	timeTenths := uint16(r.timeLeft * 10.0)
	if r.phase == protocol.PhaseCountdown {
		timeTenths = uint16(r.countdown * 10.0)
	}
	dst = protocol.AppendSnapshotHeader(dst, r.tick, c.lastInputSeq, timeTenths, r.phase, r.teamAScore, r.teamBScore)
	countIdx := len(dst) - 1
	rx, ry := r.players[c.Slot].X, r.players[c.Slot].Y
	var written uint8

	for i := range r.players {
		p := &r.players[i]
		if !p.Active {
			continue
		}
		// AOI distance interest culling: far players update at 5Hz
		if !full && uint8(i) != c.Slot {
			dx, dy := p.X-rx, p.Y-ry
			if dx*dx+dy*dy > AOIRadiusSq && (r.snapSeq%4) != 0 {
				continue
			}
		}
		cur := r.packSnapState(p)
		mask := cur.DiffMask(&c.lastSent[i], full)
		if mask == 0 {
			continue
		}
		dst = protocol.AppendPlayerDelta(dst, uint8(i), mask, &cur)
		c.lastSent[i] = cur
		written++
	}
	dst[countIdx] = written
	return dst
}

func (r *Room) broadcastSnapshots(full bool) {
	for i := range r.clients {
		c := r.clients[i]
		if c == nil {
			continue
		}
		r.snapBuf = r.BuildSnapshotFor(r.snapBuf, c, full)
		// Skip empty delta snapshots (just 10-byte header with count=0) unless keyframe
		if !full && len(r.snapBuf) <= 10 && (r.snapSeq%10) != 0 {
			continue
		}
		r.sendTo(c, r.snapBuf)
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
	buf := make([]byte, 0, 256)
	buf = append(buf, protocol.OpSRoomJoined, c.Slot, r.players[c.Slot].Team, r.Cfg.Mode, r.phase)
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
	if c != nil && c.SendFn != nil && c.SendFn(data) {
		if r.Tracker != nil {
			r.Tracker.AddOut(len(data))
		}
	}
}

func (r *Room) broadcastAll(data []byte) {
	for i := range r.clients {
		if r.clients[i] != nil {
			r.sendTo(r.clients[i], data)
		}
	}
}

func (r *Room) broadcastExcept(excludeSlot uint8, data []byte) {
	for i := range r.clients {
		if uint8(i) != excludeSlot && r.clients[i] != nil {
			r.sendTo(r.clients[i], data)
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
