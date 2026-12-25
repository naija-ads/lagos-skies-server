package room

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/naija-ads/lagos-skies-server/internal/d1"
	"github.com/naija-ads/lagos-skies-server/internal/metrics"
	"github.com/naija-ads/lagos-skies-server/internal/protocol"
	"github.com/naija-ads/lagos-skies-server/internal/sim"
)

func TestEightPlayerBandwidthAndTDMFriendlyFire(t *testing.T) {
	arena := sim.NewLagosArena()
	tracker := metrics.NewTracker(1800)
	defer tracker.Stop()
	store := d1.NewMemoryStore()

	r := New(Config{
		Code:       "TST88",
		Name:       "Bench Room",
		Mode:       protocol.ModeTDM,
		TimeMin:    3,
		MaxPlayers: 8,
	}, arena, store, tracker, nil)
	defer r.Stop()

	var bytesSent [8]atomic.Int64
	clients := make([]*Client, 8)
	for i := 0; i < 8; i++ {
		idx := i
		c := &Client{
			weaponMask: 0x3F,
			defaultWpn: uint8(i % 6),
			SendFn: func(data []byte) bool {
				bytesSent[idx].Add(int64(len(data)))
				return true
			},
		}
		if err := r.TryJoin(c, "Pilot", ""); err != 0 {
			t.Fatalf("join %d failed: %d", i, err)
		}
		clients[i] = c
	}

	// Verify 8 players active in countdown -> wait into playing or simulate ticks directly
	if inf := r.GetInfo(); inf.Players != 8 || inf.Mode != "tdm" {
		t.Fatalf("unexpected room info: %+v", inf)
	}

	// Measure per-player egress over 3 simulated active seconds (180 ticks) with all 8 moving & firing!
	var buf []byte
	for i := range clients {
		bytesSent[i].Store(0)
	}
	r.phase = protocol.PhasePlaying
	for tick := 0; tick < 180; tick++ {
		for _, c := range clients {
			p := &r.players[c.Slot]
			p.LastMoveX = 1.0
			if tick%30 > 15 {
				p.LastMoveX = -1.0
			}
			p.LastJet = 0.5
			p.AimRad = float32(tick) * 0.05
			p.WantFire = true
		}
		r.step()
	}
	_ = buf
	var totalBytes int64
	for i := range clients {
		totalBytes += bytesSent[i].Load()
	}
	avgKBps := (float64(totalBytes) / 8.0 / 3.0) / 1024.0
	t.Logf("8-player active firefight average egress per player: %.2f KB/s (total 3s: %d B)", avgKBps, totalBytes)
	if avgKBps > 3.5 {
		t.Fatalf("egress too high: %.2f KB/s/player (limit 3.5 KB/s)", avgKBps)
	}

	// Friendly fire check in TDM
	pA0 := &r.players[0]
	pA2 := &r.players[2] // both TeamA (0,2,4,6)
	pA0.Team = protocol.TeamA
	pA2.Team = protocol.TeamA
	pA0.X, pA0.Y = 500, 1000
	pA2.X, pA2.Y = 540, 1000
	pA2.HP = 100
	pA2.IsDead = false
	r.spawnBullet(510, 1000, 0, 1000, 50, pA0.Slot, pA0.Team)
	for i := 0; i < 5; i++ {
		r.stepBullets()
	}
	if pA2.HP != 100 {
		t.Fatalf("TDM friendly fire damaged teammate! HP=%d", pA2.HP)
	}
	time.Sleep(10 * time.Millisecond)
}

func BenchmarkBuildSnapshot8Players(b *testing.B) {
	arena := sim.NewLagosArena()
	r := &Room{Arena: arena, phase: protocol.PhasePlaying, timeLeft: 120}
	for i := 0; i < 8; i++ {
		r.players[i] = sim.Player{Active: true, Slot: uint8(i), X: float32(200 + i*100), Y: 900, HP: 100, MaxHP: 100, Fuel: 80, MaxFuel: 100}
	}
	c := &Client{Slot: 0}
	dst := make([]byte, 0, 512)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.players[1].X += 1.0
		dst = r.BuildSnapshotFor(dst, c, false)
	}
}
