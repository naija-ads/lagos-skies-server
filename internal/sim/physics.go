package sim

import "math"

// Exact movement constants from naija-ads-game-sdk-demo/scripts/player/player.gd
const (
	Gravity               float32 = 960.0
	GroundSpeed           float32 = 305.0
	AirJetSpeed           float32 = 385.0
	GroundAccel           float32 = 2500.0
	GroundFriction        float32 = 2200.0
	AirAccel              float32 = 1100.0
	JetAirAccel           float32 = 1850.0
	AirDrag               float32 = 1.65
	JetpackThrust         float32 = 1720.0
	JetTakeoffImpulse     float32 = 150.0
	JetFallArrestBonus    float32 = 680.0
	MaxAscentSpeed        float32 = 370.0
	MaxFallSpeed          float32 = 580.0
	JetSpoolUpRate        float32 = 11.5
	JetSpoolDownRate      float32 = 9.0
	FuelDrainPerSec       float32 = 30.0
	FuelRegenDelay        float32 = 0.35
	FuelRegenGround       float32 = 46.0
	FuelRegenAir          float32 = 17.0
	OverheatRecoveryRatio float32 = 0.18
	ReloadTime            float32 = 1.0
	RespawnWaitSec        float32 = 15.0
	PlayerMaxHP           int     = 100
	PlayerHalfW           float32 = 16.0
	PlayerHalfH           float32 = 37.0
)

type Player struct {
	Active         bool
	Slot           uint8
	Team           uint8
	Name           string
	UserID         string // empty for guests
	X, Y           float32
	VX, VY         float32
	AimRad         float32
	HP             int
	MaxHP          int
	Fuel           float32
	MaxFuel        float32
	OnFloor        bool
	Boosting       bool
	JetSpool       float32
	Overheated     bool
	RegenDelay     float32
	WeaponIdx      uint8
	WeaponMask     uint8
	Ammo           int
	MaxAmmo        int
	FireTimer      float32
	IsReloading    bool
	ReloadTimer    float32
	IsDead         bool
	RespawnTimer   float32
	AdPaused       bool
	Kills          int
	Deaths         int
	LastMoveX      float32
	LastJet        float32
	WantFire       bool
	WantReload     bool
}

func moveToward(cur, target, maxDelta float32) float32 {
	if math.Abs(float64(target-cur)) <= float64(maxDelta) {
		return target
	}
	if target > cur {
		return cur + maxDelta
	}
	return cur - maxDelta
}

func clampf(v, lo, hi float32) float32 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func (p *Player) SwitchWeapon(idx uint8) {
	if idx >= NumWeapons {
		return
	}
	if (p.WeaponMask & (1 << idx)) == 0 {
		return
	}
	if p.WeaponIdx == idx && p.MaxAmmo > 0 {
		return
	}
	spec := Weapons[idx]
	p.WeaponIdx = idx
	p.MaxAmmo = spec.MagSize
	p.Ammo = spec.MagSize
	p.IsReloading = false
	p.ReloadTimer = 0
}

func (p *Player) StepPhysics(arena *Arena, dt float32) {
	if !p.Active || p.IsDead {
		return
	}
	if p.AdPaused {
		p.VX = 0
		p.VY = 0
		p.Boosting = false
		return
	}

	if p.FireTimer > 0 {
		p.FireTimer -= dt
	}
	if p.IsReloading {
		p.ReloadTimer -= dt
		if p.ReloadTimer <= 0 {
			p.IsReloading = false
			p.Ammo = p.MaxAmmo
		}
	}

	moveDir := clampf(p.LastMoveX, -1, 1)
	jetThrottle := clampf(p.LastJet, 0, 1)
	canBoost := jetThrottle > 0.05 && p.Fuel > 0 && !p.Overheated

	targetSpool := float32(0)
	if canBoost {
		targetSpool = jetThrottle
	}
	rate := JetSpoolDownRate
	if targetSpool > p.JetSpool {
		rate = JetSpoolUpRate
	}
	p.JetSpool = moveToward(p.JetSpool, targetSpool, rate*dt)

	// Horizontal momentum
	if p.OnFloor {
		if math.Abs(float64(moveDir)) > 0.08 {
			p.VX = moveToward(p.VX, moveDir*GroundSpeed, GroundAccel*dt)
		} else {
			p.VX = moveToward(p.VX, 0, GroundFriction*dt)
		}
	} else {
		airTop := GroundSpeed * 1.08
		if canBoost {
			airTop = AirJetSpeed
		}
		if math.Abs(float64(moveDir)) > 0.08 {
			accel := AirAccel
			if canBoost {
				accel = JetAirAccel
			}
			p.VX = moveToward(p.VX, moveDir*airTop, accel*dt)
		} else {
			alpha := float32(1.0 - math.Exp(float64(-AirDrag*dt)))
			p.VX += (0 - p.VX) * alpha
		}
	}

	// Vertical gravity + jetpack
	p.VY += Gravity * dt
	if canBoost {
		if !p.Boosting && p.OnFloor && p.VY > -JetTakeoffImpulse {
			p.VY = -JetTakeoffImpulse
		}
		sp := p.JetSpool
		if sp < 0.35 {
			sp = 0.35
		}
		thrust := JetpackThrust * sp
		if p.VY > 120 {
			thrust += JetFallArrestBonus * p.JetSpool
		}
		p.VY -= thrust * dt
		if p.VY < -MaxAscentSpeed {
			p.VY = -MaxAscentSpeed
		}
		drainScale := 0.45 + 0.55*p.JetSpool
		p.Fuel -= FuelDrainPerSec * drainScale * dt
		if p.Fuel < 0 {
			p.Fuel = 0
		}
		p.RegenDelay = FuelRegenDelay
		if p.Fuel <= 0 && !p.Overheated {
			p.Overheated = true
		}
	} else {
		if p.RegenDelay > 0 {
			p.RegenDelay -= dt
		}
		if p.RegenDelay <= 0 || p.OnFloor {
			regen := FuelRegenAir
			if p.OnFloor {
				regen = FuelRegenGround
				if p.RegenDelay > 0 {
					regen *= 0.45
				}
			}
			p.Fuel += regen * dt
			if p.Fuel > p.MaxFuel {
				p.Fuel = p.MaxFuel
			}
		}
		if p.Overheated && p.Fuel >= p.MaxFuel*OverheatRecoveryRatio {
			p.Overheated = false
		}
	}
	p.Boosting = canBoost
	p.VY = clampf(p.VY, -MaxAscentSpeed*1.15, MaxFallSpeed)

	// Separate-axis AABB sweep vs arena tiles & outer walls
	p.X += p.VX * dt
	p.resolveX(arena)
	p.Y += p.VY * dt
	p.OnFloor = false
	p.resolveY(arena)
}

func (p *Player) resolveX(arena *Arena) {
	if p.X-PlayerHalfW < WorldMinX {
		p.X = WorldMinX + PlayerHalfW
		p.VX = 0
	} else if p.X+PlayerHalfW > WorldMaxX {
		p.X = WorldMaxX - PlayerHalfW
		p.VX = 0
	}
	minTX := int(math.Floor(float64((p.X - PlayerHalfW) / TileSize)))
	maxTX := int(math.Floor(float64((p.X + PlayerHalfW) / TileSize)))
	minTY := int(math.Floor(float64((p.Y - PlayerHalfH + 1) / TileSize)))
	maxTY := int(math.Floor(float64((p.Y + PlayerHalfH - 1) / TileSize)))

	for ty := minTY; ty <= maxTY; ty++ {
		for tx := minTX; tx <= maxTX; tx++ {
			bMinX, bMinY, bMaxX, bMaxY, ok := arena.TileBounds(tx, ty)
			if !ok {
				continue
			}
			if p.Y+PlayerHalfH <= bMinY || p.Y-PlayerHalfH >= bMaxY {
				continue
			}
			if p.X+PlayerHalfW > bMinX && p.X-PlayerHalfW < bMaxX {
				if p.VX > 0 {
					p.X = bMinX - PlayerHalfW
				} else if p.VX < 0 {
					p.X = bMaxX + PlayerHalfW
				}
				p.VX = 0
			}
		}
	}
}

func (p *Player) resolveY(arena *Arena) {
	if p.Y-PlayerHalfH < WorldMinY {
		p.Y = WorldMinY + PlayerHalfH
		p.VY = 0
	} else if p.Y+PlayerHalfH > WorldMaxY {
		p.Y = WorldMaxY - PlayerHalfH
		p.VY = 0
		p.OnFloor = true
	}
	minTX := int(math.Floor(float64((p.X - PlayerHalfW + 1) / TileSize)))
	maxTX := int(math.Floor(float64((p.X + PlayerHalfW - 1) / TileSize)))
	minTY := int(math.Floor(float64((p.Y - PlayerHalfH) / TileSize)))
	maxTY := int(math.Floor(float64((p.Y + PlayerHalfH) / TileSize)))

	for ty := minTY; ty <= maxTY; ty++ {
		for tx := minTX; tx <= maxTX; tx++ {
			bMinX, bMinY, bMaxX, bMaxY, ok := arena.TileBounds(tx, ty)
			if !ok {
				continue
			}
			if p.X+PlayerHalfW <= bMinX || p.X-PlayerHalfW >= bMaxX {
				continue
			}
			if p.Y+PlayerHalfH > bMinY && p.Y-PlayerHalfH < bMaxY {
				if p.VY >= 0 {
					p.Y = bMinY - PlayerHalfH
					p.VY = 0
					p.OnFloor = true
				} else {
					p.Y = bMaxY + PlayerHalfH
					p.VY = 0
				}
			}
		}
	}
}
