package sim

// WeaponSpec mirrors naija-ads-game-sdk-demo/scripts/weapons/weapon_data.gd exactly.
type WeaponSpec struct {
	ID       string
	Price    int
	Damage   int
	Cooldown float32
	MagSize  int
	Pellets  int
	Spread   float32
	Speed    float32
	MuzzleX  float32
}

const NumWeapons = 6

var Weapons = [NumWeapons]WeaponSpec{
	{ID: "smg", Price: 0, Damage: 16, Cooldown: 0.11, MagSize: 30, Pellets: 1, Spread: 0.05, Speed: 980, MuzzleX: 40},
	{ID: "rifle", Price: 45, Damage: 26, Cooldown: 0.17, MagSize: 24, Pellets: 1, Spread: 0.03, Speed: 1100, MuzzleX: 48},
	{ID: "shotgun", Price: 25, Damage: 14, Cooldown: 0.55, MagSize: 8, Pellets: 5, Spread: 0.18, Speed: 880, MuzzleX: 46},
	{ID: "pistol", Price: 12, Damage: 22, Cooldown: 0.24, MagSize: 12, Pellets: 1, Spread: 0.02, Speed: 1020, MuzzleX: 34},
	{ID: "sniper", Price: 70, Damage: 75, Cooldown: 0.95, MagSize: 5, Pellets: 1, Spread: 0.005, Speed: 1600, MuzzleX: 54},
	{ID: "minigun", Price: 100, Damage: 12, Cooldown: 0.07, MagSize: 60, Pellets: 1, Spread: 0.08, Speed: 1050, MuzzleX: 50},
}

func WeaponIndexByID(id string) int {
	for i := range Weapons {
		if Weapons[i].ID == id {
			return i
		}
	}
	return -1
}

// JetpackSpec mirrors naija-ads-game-sdk-demo/scripts/player/jetpack_data.gd.
type JetpackSpec struct {
	ID           string
	Price        int
	HasDash      bool
	DashCooldown float32
}

const NumJetpacks = 4

var Jetpacks = [NumJetpacks]JetpackSpec{
	{ID: "starter", Price: 0, HasDash: false, DashCooldown: 0},
	{ID: "eko_dash", Price: 30, HasDash: true, DashCooldown: 5.0},
	{ID: "third_mainland", Price: 60, HasDash: true, DashCooldown: 5.0},
	{ID: "naija_apex", Price: 95, HasDash: true, DashCooldown: 5.0},
}

func JetpackIndexByID(id string) int {
	for i := range Jetpacks {
		if Jetpacks[i].ID == id {
			return i
		}
	}
	return -1
}

// SpreadOffset returns deterministic pellet angular spread matching Godot's BinaryCodec.spread_offset.
func SpreadOffset(seed uint16, pelletIdx int, spread float32) float32 {
	if spread <= 0 {
		return 0
	}
	s := uint32(seed) + uint32(pelletIdx)*7919
	s = (s*25173 + 13849) & 0xFFFF
	t := float32(s)/32767.5 - 1.0 // -1..+1
	return t * spread
}
