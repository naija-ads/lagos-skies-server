package sim

// Exact mirror of naija-ads-game-sdk-demo/scripts/arena/lagos_arena.gd
const (
	TileSize   float32 = 64.0
	GridW      int     = 44
	GridH      int     = 24
	WorldMinX  float32 = 0.0
	WorldMaxX  float32 = 2624.0
	WorldMinY  float32 = 0.0
	WorldMaxY  float32 = 1344.0
	MaxCrates  int     = 8
	NumSpawns  int     = 6
)

const (
	TileEmpty    uint8 = 0
	TileFloating uint8 = 1 // 64x50 deck collider (top = y*64, bottom = y*64+50)
	TileSolid    uint8 = 2 // 64x64 full solid
)

type Vec2 struct {
	X, Y float32
}

type Arena struct {
	Tiles   [GridW * GridH]uint8
	Spawns  [NumSpawns]Vec2
	Crates  [MaxCrates]Vec2
}

func NewLagosArena() *Arena {
	a := &Arena{
		Spawns: [NumSpawns]Vec2{
			{X: 256, Y: 1115},
			{X: 1312, Y: 1179},
			{X: 2368, Y: 1115},
			{X: 736, Y: 923},
			{X: 1888, Y: 923},
			{X: 1312, Y: 667},
		},
		Crates: [MaxCrates]Vec2{
			{X: 260, Y: 1130},
			{X: 2360, Y: 1130},
			{X: 1312, Y: 1194},
			{X: 736, Y: 938},
			{X: 1888, Y: 938},
			{X: 1312, Y: 682},
			{X: 544, Y: 490},
			{X: 2080, Y: 490},
		},
	}

	// 1. Grounded platforms (full 64x64 solid)
	for x := 0; x <= 40; x++ {
		a.set(x, 21, TileSolid)
	}
	for x := 1; x <= 6; x++ {
		a.set(x, 18, TileSolid)
		a.set(x, 19, TileSolid)
		a.set(x, 20, TileSolid)
	}
	for x := 17; x <= 23; x++ {
		a.set(x, 19, TileSolid)
		a.set(x, 20, TileSolid)
	}
	for x := 34; x <= 39; x++ {
		a.set(x, 18, TileSolid)
		a.set(x, 19, TileSolid)
		a.set(x, 20, TileSolid)
	}

	// 2. Six floating 9-tile platforms (64x50 deck)
	a.placeFloating(7, 15, 9)
	a.placeFloating(25, 15, 9)
	a.placeFloating(16, 11, 9)
	a.placeFloating(4, 8, 9)
	a.placeFloating(28, 8, 9)
	a.placeFloating(16, 5, 9)

	return a
}

func (a *Arena) set(x, y int, kind uint8) {
	if x >= 0 && x < GridW && y >= 0 && y < GridH {
		a.Tiles[y*GridW+x] = kind
	}
}

func (a *Arena) placeFloating(startX, y, width int) {
	for i := 0; i < width; i++ {
		a.set(startX+i, y, TileFloating)
	}
}

func (a *Arena) TileAt(tx, ty int) uint8 {
	if tx < 0 || tx >= GridW || ty < 0 || ty >= GridH {
		return TileEmpty
	}
	return a.Tiles[ty*GridW+tx]
}

// TileBounds returns the world AABB of tile (tx, ty) if solid, else ok=false.
func (a *Arena) TileBounds(tx, ty int) (minX, minY, maxX, maxY float32, ok bool) {
	kind := a.TileAt(tx, ty)
	if kind == TileEmpty {
		return 0, 0, 0, 0, false
	}
	minX = float32(tx) * TileSize
	maxX = minX + TileSize
	minY = float32(ty) * TileSize
	if kind == TileFloating {
		maxY = minY + 50.0
	} else {
		maxY = minY + TileSize
	}
	return minX, minY, maxX, maxY, true
}

// IsSolidPoint matches bullet_manager.gd swept terrain collision check.
func (a *Arena) IsSolidPoint(wx, wy float32) bool {
	if wx < WorldMinX || wx > WorldMaxX || wy < WorldMinY {
		return true
	}
	tx := int(wx / TileSize)
	ty := int(wy / TileSize)
	if wx < 0 {
		tx--
	}
	if wy < 0 {
		ty--
	}
	_, minY, _, maxY, ok := a.TileBounds(tx, ty)
	if !ok {
		return false
	}
	return wy >= minY && wy <= maxY
}
