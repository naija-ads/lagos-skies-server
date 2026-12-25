package sim

import (
	"math"
	"testing"
)

func TestFloatingPlatformAndWallCollision(t *testing.T) {
	a := NewLagosArena()
	// Center floating platform starts at tile (16, 11) -> top y=704, bottom y=754
	_, minY, _, maxY, ok := a.TileBounds(16, 11)
	if !ok || minY != 704 || maxY != 754 {
		t.Fatalf("floating deck mismatch: ok=%v minY=%v maxY=%v", ok, minY, maxY)
	}
	p := Player{Active: true, X: 1312, Y: 660, HP: 100, MaxHP: 100, Fuel: 100, MaxFuel: 100}
	for i := 0; i < 60; i++ {
		p.StepPhysics(a, 1.0/60.0)
	}
	if !p.OnFloor {
		t.Fatalf("player should land on center floating platform (y=%v)", p.Y)
	}
	if math.Abs(float64(p.Y-(704-PlayerHalfH))) > 1.0 {
		t.Fatalf("unexpected resting Y: got %v want %v", p.Y, 704-PlayerHalfH)
	}
}

func TestJetpackDrainAndOverheat(t *testing.T) {
	a := NewLagosArena()
	p := Player{Active: true, X: 1312, Y: 1150, HP: 100, MaxHP: 100, Fuel: 100, MaxFuel: 100, LastJet: 1.0}
	for i := 0; i < 360; i++ {
		p.StepPhysics(a, 1.0/60.0)
	}
	if !p.Overheated {
		t.Fatalf("jetpack should overheat after sustained burn (fuel=%v)", p.Fuel)
	}
	p.LastJet = 0
	for i := 0; i < 120; i++ {
		p.StepPhysics(a, 1.0/60.0)
	}
	if p.Overheated {
		t.Fatalf("jetpack should recover after resting (fuel=%v)", p.Fuel)
	}
}

func TestDeterministicSpread(t *testing.T) {
	a := SpreadOffset(4242, 2, 0.18)
	b := SpreadOffset(4242, 2, 0.18)
	if a != b {
		t.Fatalf("spread not deterministic: %v vs %v", a, b)
	}
	if math.Abs(float64(a)) > 0.18 {
		t.Fatalf("spread exceeded bound: %v", a)
	}
}

func TestRewindBuffer(t *testing.T) {
	var players [8]Player
	var rb RewindBuffer
	for tick := 1; tick <= 6; tick++ {
		players[0] = Player{Active: true, X: float32(tick * 100), Y: 500}
		rb.Record(&players)
	}
	pos, ok := rb.PosAt(0, 2)
	if !ok || pos.X != 400 {
		t.Fatalf("expected X=400 2 ticks ago, got ok=%v pos=%+v", ok, pos)
	}
}
