package room

import (
	"sync/atomic"
	"testing"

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
