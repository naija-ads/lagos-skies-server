package room

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/naija-ads/lagos-skies-server/internal/d1"
	"github.com/naija-ads/lagos-skies-server/internal/metrics"
	"github.com/naija-ads/lagos-skies-server/internal/protocol"
	"github.com/naija-ads/lagos-skies-server/internal/sim"
)

func TestInstantRelayStateCrateAndHit(t *testing.T) {
	arena := sim.NewLagosArena()
	tracker := metrics.NewTracker(1800)
	defer tracker.Stop()
	store := d1.NewMemoryStore()

	r := New(Config{
		Code:       "RLY01",
		Name:       "Relay Test",
		Mode:       protocol.ModeTDM,
		TimeMin:    3,
		MaxPlayers: 4,
	}, arena, store, tracker, nil)
	defer r.Stop()

	var counts [2]atomic.Int64
	var lastOp [2]atomic.Uint32
	var lastCrate [2]atomic.Uint32
	makeClient := func(idx int) *Client {
		return &Client{
			weaponMask: 0x3F,
			defaultWpn: 0,
			SendFn: func(data []byte) bool {
				counts[idx].Add(1)
				if len(data) > 0 {
					lastOp[idx].Store(uint32(data[0]))
					if data[0] == protocol.OpSCrate && len(data) >= 3 {
						lastCrate[idx].Store(uint32(data[1]) | (uint32(data[2]) << 8))
					}
				}
				return true
			},
		}
	}

	c0 := makeClient(0)
	c1 := makeClient(1)
	if err := r.TryJoin(c0, "Alpha", ""); err != 0 {
		t.Fatalf("join c0 failed: %d", err)
	}
	if err := r.TryJoin(c1, "Bravo", ""); err != 0 {
		t.Fatalf("join c1 failed: %d", err)
	}

	// 1. State relay goes ONLY to other player (no echo to sender!)
	counts[0].Store(0)
	counts[1].Store(0)
	var st [13]byte
	st[0] = protocol.OpCState
	r.handlePacket(c0, st[:])
	if counts[0].Load() != 0 {
		t.Fatalf("sender should NOT receive echo of own state, got %d", counts[0].Load())
	}
	if counts[1].Load() != 1 || uint8(lastOp[1].Load()) != protocol.OpSPlayerState {
		t.Fatalf("other client should receive OpSPlayerState, got count=%d op=%d", counts[1].Load(), lastOp[1].Load())
	}

	// 2. Shot relay goes ONLY to other player
	counts[0].Store(0)
	counts[1].Store(0)
	var sh [10]byte
	sh[0] = protocol.OpCShot
	r.handlePacket(c0, sh[:])
	if counts[0].Load() != 0 || counts[1].Load() != 1 || uint8(lastOp[1].Load()) != protocol.OpSShot {
		t.Fatalf("shot relay mismatch: c0=%d c1=%d op=%d", counts[0].Load(), counts[1].Load(), lastOp[1].Load())
	}

	// 3. Crate pickup claim immediately marks crate broken+empty and broadcasts to other client
	cr := []byte{protocol.OpCCrate, 2, protocol.CrateBrokenEmpty}
	r.handlePacket(c0, cr)
	if !r.crates[2].Broken || r.crates[2].PickupActive {
		t.Fatalf("crate 2 should be broken & claimed: %+v", r.crates[2])
	}
	gotCrate := lastCrate[1].Load()
	if (gotCrate&0xFF) != 2 || uint8(gotCrate>>8) != protocol.CrateBrokenEmpty {
		t.Fatalf("expected crate 2 state 2 relayed to c1, got %d", gotCrate)
	}

	// 4. Hit -> death increments score cleanly
	r.phase = protocol.PhasePlaying
	r.players[c1.Slot].HP = 25
	r.players[c1.Slot].IsDead = false
	hit := []byte{protocol.OpCHit, c1.Slot, 30, 10, 0, 0}
	r.handlePacket(c0, hit)
	if !r.players[c1.Slot].IsDead || r.teamAScore != 1 {
		t.Fatalf("expected c1 dead and TeamA score=1, got dead=%v score=%d", r.players[c1.Slot].IsDead, r.teamAScore)
	}
}

func TestSpectatorObservesFullRoomWithoutAffectingMatch(t *testing.T) {
	arena := sim.NewLagosArena()
	tracker := metrics.NewTracker(1800)
	defer tracker.Stop()
	store := d1.NewMemoryStore()

	r := New(Config{
		Code:       "SPC01",
		Name:       "Spectator Test",
		Mode:       protocol.ModeFFA,
		TimeMin:    3,
		MaxPlayers: 2,
	}, arena, store, tracker, nil)
	defer r.Stop()

	var p0Count, p1Count, specCount atomic.Int64
	var specLastOp atomic.Uint32
	var specJoinSlot, specJoinTeam atomic.Uint32

	p0 := &Client{SendFn: func([]byte) bool { p0Count.Add(1); return true }}
	p1 := &Client{SendFn: func([]byte) bool { p1Count.Add(1); return true }}
	pExtra := &Client{SendFn: func([]byte) bool { return true }}
	spec := &Client{SendFn: func(data []byte) bool {
		specCount.Add(1)
		if len(data) > 0 {
			specLastOp.Store(uint32(data[0]))
			if data[0] == protocol.OpSRoomJoined && len(data) >= 3 {
				specJoinSlot.Store(uint32(data[1]))
				specJoinTeam.Store(uint32(data[2]))
			}
		}
		return true
	}}

	if err := r.TryJoin(p0, "Alpha", "u0"); err != 0 {
		t.Fatalf("p0 join failed: %d", err)
	}
	if err := r.TryJoin(p1, "Bravo", "u1"); err != 0 {
		t.Fatalf("p1 join failed: %d", err)
	}
	// Room is full for players
	if err := r.TryJoin(pExtra, "Extra", "u2"); err != protocol.ErrCodeRoomFull {
		t.Fatalf("expected ErrCodeRoomFull, got %d", err)
	}
	// Spectator CAN still join the full room
	if err := r.TrySpectate(spec, "Watcher", "u3"); err != 0 {
		t.Fatalf("spectator join failed: %d", err)
	}
	if uint8(specJoinSlot.Load()) != protocol.SlotSpectator || uint8(specJoinTeam.Load()) != protocol.TeamSpectator {
		t.Fatalf("expected spectator slot/team (255/254), got %d/%d", specJoinSlot.Load(), specJoinTeam.Load())
	}
	inf := r.GetInfo()
	if inf.Players != 2 || inf.Spectators != 1 {
		t.Fatalf("expected players=2 spectators=1, got %+v", inf)
	}

	// Player state relays to both other player and spectator
	specCount.Store(0)
	var st [13]byte
	st[0] = protocol.OpCState
	r.handlePacket(p0, st[:])
	if specCount.Load() != 1 || uint8(specLastOp.Load()) != protocol.OpSPlayerState {
		t.Fatalf("spectator did not receive state relay: count=%d op=%d", specCount.Load(), specLastOp.Load())
	}

	// Spectator combat packets must be ignored completely
	p0Count.Store(0)
	p1Count.Store(0)
	var fakeShot [10]byte
	fakeShot[0] = protocol.OpCShot
	r.handlePacket(spec, fakeShot[:])
	if p0Count.Load() != 0 || p1Count.Load() != 0 {
		t.Fatalf("spectator shot should be ignored, got p0=%d p1=%d", p0Count.Load(), p1Count.Load())
	}

	// Leaving spectator decrements spectator count cleanly
	r.Leave(spec)
	// Sync through actor with a dummy GetInfo poll
	for i := 0; i < 20; i++ {
		if r.GetInfo().Spectators == 0 {
			break
		}
	}
}

func parseRoomJoinedPlayers(t *testing.T, b []byte) (phase uint8, names []string) {
	t.Helper()
	if len(b) < 16 || b[0] != protocol.OpSRoomJoined {
		t.Fatalf("expected OpSRoomJoined, got %v", b)
	}
	phase = b[4]
	pos := 13
	codeLen := int(b[pos])
	pos += 1 + codeLen
	rnameLen := int(b[pos])
	pos += 1 + rnameLen
	cnt := int(b[pos])
	pos++
	names = make([]string, 0, cnt)
	for i := 0; i < cnt; i++ {
		pos += 10 // slot, team, wpn, kills, deaths, dead, x(u16), y(u16)
		nlen := int(b[pos])
		pos++
		names = append(names, string(b[pos:pos+nlen]))
		pos += nlen
	}
	return phase, names
}

func TestPlayAgainShowsOnlyOptedInPlayers(t *testing.T) {
	arena := sim.NewLagosArena()
	tracker := metrics.NewTracker(1800)
	defer tracker.Stop()
	store := d1.NewMemoryStore()

	r := New(Config{
		Code:       "RMT01",
		Name:       "Rematch Isolation",
		Mode:       protocol.ModeFFA,
		TimeMin:    3,
		KillLimit:  1,
		MaxPlayers: 4,
	}, arena, store, tracker, nil)
	defer r.Stop()

	type inbox struct {
		ch chan []byte
	}
	makeBox := func() (*Client, *inbox) {
		ib := &inbox{ch: make(chan []byte, 64)}
		c := &Client{
			weaponMask: 0x01,
			defaultWpn: 0,
			SendFn: func(data []byte) bool {
				cp := make([]byte, len(data))
				copy(cp, data)
				ib.ch <- cp
				return true
			},
		}
		return c, ib
	}
	waitOp := func(ib *inbox, wantOp uint8) []byte {
		t.Helper()
		for i := 0; i < 64; i++ {
			pkt := <-ib.ch
			if len(pkt) > 0 && pkt[0] == wantOp {
				return pkt
			}
		}
		t.Fatalf("did not receive opcode 0x%02x", wantOp)
		return nil
	}
	drain := func(ib *inbox) {
		for {
			select {
			case <-ib.ch:
			default:
				return
			}
		}
	}

	cA, boxA := makeBox()
	cB, boxB := makeBox()
	cC, boxC := makeBox()
	cSpec, boxSpec := makeBox()

	if err := r.TryJoin(cA, "Alpha", "uA"); err != 0 {
		t.Fatalf("join A: %d", err)
	}
	if err := r.TryJoin(cB, "Bravo", "uB"); err != 0 {
		t.Fatalf("join B: %d", err)
	}
	if err := r.TryJoin(cC, "Charlie", "uC"); err != 0 {
		t.Fatalf("join C: %d", err)
	}
	if err := r.TrySpectate(cSpec, "Watcher", "uS"); err != 0 {
		t.Fatalf("spectate: %d", err)
	}

	// Wait for countdown -> startMatch (3s countdown would be slow; fast-forward via actor safely)
	// Instead, finish match directly inside actor by sending a lethal hit once playing:
	// Wait for initial OpSRoomJoined on all clients first
	waitOp(boxA, protocol.OpSRoomJoined)
	waitOp(boxB, protocol.OpSRoomJoined)
	waitOp(boxC, protocol.OpSRoomJoined)
	waitOp(boxSpec, protocol.OpSRoomJoined)

	// Force transition to playing by waiting for natural 3s countdown? Too slow for unit test;
	// stop ticker isn't needed: test helper stops room? No — send a sync check by stopping and calling
	// methods directly OR just wait 3.2s once — 3.2s is fast and exercises the real actor end-to-end with -race!
	waitOp(boxA, protocol.OpSPhaseChange) // countdown
	for {
		pkt := waitOp(boxA, protocol.OpSPhaseChange)
		if len(pkt) >= 2 && pkt[1] == protocol.PhasePlaying {
			break
		}
	}

	// Alpha eliminates Bravo -> KillLimit=1 triggers finishMatch()
	drain(boxA)
	drain(boxB)
	drain(boxC)
	drain(boxSpec)
	r.ForwardPacket(cA, []byte{protocol.OpCHit, cB.Slot, 120, 0, 0, 0})

	waitOp(boxA, protocol.OpSMatchOver)
	waitOp(boxB, protocol.OpSMatchOver)
	waitOp(boxC, protocol.OpSMatchOver)
	waitOp(boxSpec, protocol.OpSMatchOver)

	// Drain any remaining match-end packets
	drain(boxA)
	drain(boxB)
	drain(boxC)
	drain(boxSpec)

	if inf := r.GetInfo(); inf.Players != 0 || inf.Phase != "match_over" {
		t.Fatalf("expected 0 active players in match_over after finishMatch, got %+v", inf)
	}

	// Stray state packet from Charlie (still on Match Over) must NOT leak to anyone
	var stray [13]byte
	stray[0] = protocol.OpCState
	r.ForwardPacket(cC, stray[:])

	// 1. ONLY Alpha clicks Play Again -> must see ONLY Alpha in PhaseWaiting
	r.ForwardPacket(cA, []byte{protocol.OpCPlayAgain, 0, 0x01, 0})
	joinedA := waitOp(boxA, protocol.OpSRoomJoined)
	phaseA, namesA := parseRoomJoinedPlayers(t, joinedA)
	if phaseA != protocol.PhaseWaiting {
		t.Fatalf("expected PhaseWaiting with only 1 rematched player, got %d", phaseA)
	}
	if len(namesA) != 1 || namesA[0] != "Alpha" {
		t.Fatalf("expected ONLY [Alpha] after Alpha clicks Play Again, got %v", namesA)
	}
	if inf := r.GetInfo(); inf.Players != 1 || inf.Phase != "waiting" {
		t.Fatalf("expected players=1 waiting, got %+v", inf)
	}

	// Spectator clicks Keep Spectating -> must see ONLY Alpha
	drain(boxSpec)
	r.ForwardPacket(cSpec, []byte{protocol.OpCPlayAgain, 0, 0x01, 0})
	joinedSpec := waitOp(boxSpec, protocol.OpSRoomJoined)
	_, namesSpec := parseRoomJoinedPlayers(t, joinedSpec)
	if len(namesSpec) != 1 || namesSpec[0] != "Alpha" {
		t.Fatalf("spectator should ONLY see [Alpha], got %v", namesSpec)
	}

	// Idle Bravo & Charlie must have received ZERO packets while sitting on Match Over
	select {
	case pkt := <-boxB.ch:
		t.Fatalf("idle post-match Bravo should not receive arena packet 0x%02x", pkt[0])
	default:
	}
	select {
	case pkt := <-boxC.ch:
		t.Fatalf("idle post-match Charlie should not receive arena packet 0x%02x", pkt[0])
	default:
	}

	// 2. Bravo clicks Play Again -> must see ONLY [Alpha, Bravo], NOT Charlie; countdown starts!
	r.ForwardPacket(cB, []byte{protocol.OpCPlayAgain, 0, 0x01, 0})
	joinedB := waitOp(boxB, protocol.OpSRoomJoined)
	_, namesB := parseRoomJoinedPlayers(t, joinedB)
	if len(namesB) != 2 || namesB[0] != "Alpha" || namesB[1] != "Bravo" {
		t.Fatalf("expected ONLY [Alpha, Bravo] after Bravo clicks Play Again, got %v", namesB)
	}
	waitOp(boxA, protocol.OpSPlayerJoin)
	phasePkt := waitOp(boxA, protocol.OpSPhaseChange)
	if len(phasePkt) < 2 || phasePkt[1] != protocol.PhaseCountdown {
		t.Fatalf("expected PhaseCountdown once 2 players opted in, got %v", phasePkt)
	}

	// 3. Charlie leaves from Match Over -> does NOT disturb Alpha/Bravo or emit spurious PlayerLeave
	drain(boxA)
	r.Leave(cC)
	if inf := r.GetInfo(); inf.Players != 2 {
		t.Fatalf("expected 2 opted-in players remaining, got %+v", inf)
	}
	select {
	case pkt := <-boxA.ch:
		if pkt[0] == protocol.OpSPlayerLeave {
			t.Fatalf("leaving postMatch player Charlie should NOT emit OpSPlayerLeave to active match")
		}
	default:
	}
}

func TestFinishMatchRecordsCoinsAndStatsInStore(t *testing.T) {
	arena := sim.NewLagosArena()
	tracker := metrics.NewTracker(1800)
	defer tracker.Stop()
	store := d1.NewMemoryStore()

	uA, err := store.SignInGoogle(context.Background(), "sub-rec-a", "a@lagos.dev", "AlphaRec", 10, 0, []string{"smg"}, "smg", []string{"starter"}, "starter", "tok-a", time.Now().Add(time.Hour))
	if err != nil {
		t.Fatalf("seed A: %v", err)
	}
	uB, err := store.SignInGoogle(context.Background(), "sub-rec-b", "b@lagos.dev", "BravoRec", 10, 0, []string{"smg"}, "smg", []string{"starter"}, "starter", "tok-b", time.Now().Add(time.Hour))
	if err != nil {
		t.Fatalf("seed B: %v", err)
	}

	r := New(Config{
		Code:       "REC01",
		Name:       "RecordMatch Regression",
		Mode:       protocol.ModeFFA,
		TimeMin:    3,
		KillLimit:  1,
		MaxPlayers: 4,
	}, arena, store, tracker, nil)
	defer r.Stop()

	boxA := make(chan []byte, 64)
	cA := &Client{SendFn: func(d []byte) bool { cp := append([]byte(nil), d...); boxA <- cp; return true }}
	cB := &Client{SendFn: func([]byte) bool { return true }}
	if err := r.TryJoin(cA, uA.Username, uA.ID); err != 0 {
		t.Fatalf("join A: %d", err)
	}
	if err := r.TryJoin(cB, uB.Username, uB.ID); err != 0 {
		t.Fatalf("join B: %d", err)
	}
	// Wait until match enters PhasePlaying
	deadline := time.After(5 * time.Second)
	for {
		select {
		case pkt := <-boxA:
			if len(pkt) >= 2 && pkt[0] == protocol.OpSPhaseChange && pkt[1] == protocol.PhasePlaying {
				goto playing
			}
		case <-deadline:
			t.Fatalf("timed out waiting for PhasePlaying")
		}
	}
playing:
	r.ForwardPacket(cA, []byte{protocol.OpCHit, cB.Slot, 120, 0, 0, 0})
	// Wait for OpSMatchOver
	for {
		select {
		case pkt := <-boxA:
			if len(pkt) > 0 && pkt[0] == protocol.OpSMatchOver {
				goto over
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for OpSMatchOver")
		}
	}
over:
	// Async RecordMatch goroutine should credit Alpha with +1 coin, +1 kill, +1 win
	var gotA d1.User
	for i := 0; i < 40; i++ {
		gotA, _ = store.GetUserBySession(context.Background(), "tok-a")
		if gotA.Coins == 11 && gotA.Wins == 1 && gotA.TotalKills == 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if gotA.Coins != 11 || gotA.Wins != 1 || gotA.TotalKills != 1 || gotA.MatchesPlayed != 1 {
		t.Fatalf("RecordMatch did not persist online match coins/stats: got %+v", gotA)
	}
	gotB, _ := store.GetUserBySession(context.Background(), "tok-b")
	if gotB.TotalDeaths != 1 || gotB.MatchesPlayed != 1 {
		t.Fatalf("RecordMatch did not persist loser stats: got %+v", gotB)
	}
}

func TestRejoinSameUserEvictsGhostInstance(t *testing.T) {
	arena := sim.NewLagosArena()
	tracker := metrics.NewTracker(1800)
	defer tracker.Stop()
	store := d1.NewMemoryStore()

	r := New(Config{
		Code:       "GHST1",
		Name:       "Ghost Evict",
		Mode:       protocol.ModeFFA,
		TimeMin:    3,
		MaxPlayers: 2,
	}, arena, store, tracker, nil)
	defer r.Stop()

	boxA1 := make(chan []byte, 32)
	boxA2 := make(chan []byte, 32)
	boxB := make(chan []byte, 32)
	var oldClosed atomic.Bool

	cA1 := &Client{
		weaponMask: 0x01,
		SendFn:     func(d []byte) bool { boxA1 <- append([]byte(nil), d...); return true },
		CloseFn:    func() { oldClosed.Store(true) },
	}
	cB := &Client{
		weaponMask: 0x01,
		SendFn:     func(d []byte) bool { boxB <- append([]byte(nil), d...); return true },
	}
	cA2 := &Client{
		weaponMask: 0x01,
		SendFn:     func(d []byte) bool { boxA2 <- append([]byte(nil), d...); return true },
	}

	if err := r.TryJoin(cA1, "Alpha", "user-alpha"); err != 0 {
		t.Fatalf("join cA1 failed: %d", err)
	}
	if err := r.TryJoin(cB, "Bravo", "user-bravo"); err != 0 {
		t.Fatalf("join cB failed: %d", err)
	}
	// Drain B's initial packets
	for len(boxB) > 0 {
		<-boxB
	}

	// Room is full (2/2), and cA1 never cleanly disconnected.
	// Rejoining as user-alpha must evict cA1 first instead of returning RoomFull or showing a ghost.
	if err := r.TryJoin(cA2, "Alpha", "user-alpha"); err != 0 {
		t.Fatalf("rejoin cA2 failed: %d", err)
	}

	// Wait briefly for async CloseFn goroutine
	for i := 0; i < 40 && !oldClosed.Load(); i++ {
		time.Sleep(10 * time.Millisecond)
	}
	if !oldClosed.Load() {
		t.Fatalf("expected stale client cA1 CloseFn to be called on rejoin")
	}

	// cA2's OpSRoomJoined must contain [Alpha, Bravo] once each (no ghost duplicate of Alpha!)
	joinedPkt := <-boxA2
	_, names := parseRoomJoinedPlayers(t, joinedPkt)
	if len(names) != 2 {
		t.Fatalf("expected exactly 2 players in rejoined roster (no ghost), got %v", names)
	}
	alphaCount := 0
	for _, n := range names {
		if n == "Alpha" {
			alphaCount++
		}
	}
	if alphaCount != 1 {
		t.Fatalf("expected exactly 1 Alpha in roster, got %v", names)
	}
	if inf := r.GetInfo(); inf.Players != 2 {
		t.Fatalf("expected players=2, got %+v", inf)
	}

	// Bravo must have received OpSPlayerLeave for cA1 followed by OpSPlayerJoin for cA2
	sawLeave := false
	sawJoin := false
	for len(boxB) > 0 {
		pkt := <-boxB
		if pkt[0] == protocol.OpSPlayerLeave && pkt[1] == cA1.Slot {
			sawLeave = true
		}
		if pkt[0] == protocol.OpSPlayerJoin && sawLeave {
			sawJoin = true
		}
	}
	if !sawLeave || !sawJoin {
		t.Fatalf("expected Bravo to observe OpSPlayerLeave then OpSPlayerJoin (leave=%v join=%v)", sawLeave, sawJoin)
	}

	// Late Leave(cA1) from closing old goroutine must be a safe no-op and NOT remove cA2!
	r.Leave(cA1)
	time.Sleep(40 * time.Millisecond)
	if inf := r.GetInfo(); inf.Players != 2 {
		t.Fatalf("late Leave(cA1) should not evict cA2; got %+v", inf)
	}
}
