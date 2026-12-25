package sim

import "math"

const (
	MaxBullets   = 96
	HitRadiusSq  = float32(25.0 * 25.0)
	CrateRadSq   = float32(26.0 * 26.0)
	CrateMaxHP   = 45
	CrateRespawn = float32(18.0)
	PickupHeal   = 35
	PickupRadSq  = float32(34.0 * 34.0)
	RewindDepth  = 12 // 12 snapshots * ~16.6ms (or 200ms window)
)

type Bullet struct {
	Active  bool
	X, Y    float32
	VX, VY  float32
	Dmg     int
	Age     float32
	Life    float32
	Shooter uint8
	Team    uint8
}

type Crate struct {
	HP           int
	Broken       bool
	PickupActive bool
	RespawnTimer float32
}

// RewindBuffer stores recent player coordinates for lag-compensated hit detection.
type RewindBuffer struct {
	history [RewindDepth][8]Vec2
	valid   [RewindDepth][8]bool
	head    int
}

func (rb *RewindBuffer) Record(players *[8]Player) {
	idx := rb.head
	for i := 0; i < 8; i++ {
		if players[i].Active && !players[i].IsDead {
			rb.history[idx][i] = Vec2{X: players[i].X, Y: players[i].Y}
			rb.valid[idx][i] = true
		} else {
			rb.valid[idx][i] = false
		}
	}
	rb.head = (idx + 1) % RewindDepth
}

func (rb *RewindBuffer) PosAt(slot int, ticksAgo int) (Vec2, bool) {
	if ticksAgo <= 0 || ticksAgo >= RewindDepth || slot < 0 || slot >= 8 {
		return Vec2{}, false
	}
	idx := (rb.head - 1 - ticksAgo + RewindDepth*2) % RewindDepth
	return rb.history[idx][slot], rb.valid[idx][slot]
}

// DistSqPointToSegment returns shortest squared distance from (px,py) to segment (x0,y0)-(x1,y1).
func DistSqPointToSegment(px, py, x0, y0, x1, y1 float32) float32 {
	dx := x1 - x0
	dy := y1 - y0
	l2 := dx*dx + dy*dy
	if l2 < 0.0001 {
		ddx := px - x0
		ddy := py - y0
		return ddx*ddx + ddy*ddy
	}
	t := ((px-x0)*dx + (py-y0)*dy) / l2
	if t < 0 {
		t = 0
	} else if t > 1 {
		t = 1
	}
	cx := x0 + dx*t
	cy := y0 + dy*t
	ddx := px - cx
	ddy := py - cy
	return ddx*ddx + ddy*ddy
}

// SweepWall checks terrain along bullet segment in ~24px steps.
func SweepWall(arena *Arena, x0, y0, x1, y1 float32) bool {
	dx := x1 - x0
	dy := y1 - y0
	dist := float32(math.Sqrt(float64(dx*dx + dy*dy)))
	steps := int(math.Ceil(float64(dist / 24.0)))
	if steps < 1 {
		steps = 1
	}
	for s := 1; s <= steps; s++ {
		t := float32(s) / float32(steps)
		if arena.IsSolidPoint(x0+dx*t, y0+dy*t) {
			return true
		}
	}
	return false
}
