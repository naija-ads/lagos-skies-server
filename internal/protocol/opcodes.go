package protocol

// Wire opcodes — little-endian binary WebSocket frames (opcode 0x02).
// Client-authoritative instant relay protocol:
//   - Clients simulate their own 30 FPS movement, bullets, and crate pickups locally.
//   - Clients send OpCState ONLY while moving/aiming/changing state (0 B when idle!).
//   - Server relays positions, bullets, hits, and crate events immediately (< 0.1 ms).

// Client -> Server (0x01..0x0F)
const (
	OpCState      uint8 = 0x01 // 13 B: op x(u16) y(u16) vx(i16) vy(i16) aim(i16) hp(u8) state(u8)
	OpCPing       uint8 = 0x02 // 5 B: op clientMsec(u32)
	OpCShot       uint8 = 0x03 // 10 B: op wpn(u8) x(u16) y(u16) aim(i16) seed(u16)
	OpCJoinRoom   uint8 = 0x04 // var: join room handshake
	OpCPlayAgain  uint8 = 0x05 // 4 B: op overcharge wpnMask defWpn
	OpCSwitchTeam uint8 = 0x06 // 2 B: op team
	OpCHit        uint8 = 0x07 // 6 B: op victimSlot(u8) dmg(u8) kbX(i8) kbY(i8) flags(u8)
	OpCCrate      uint8 = 0x08 // 3 B: op crateIdx(u8) state(u8: 1=broken_pickup, 2=claimed)
	OpCRespawn    uint8 = 0x09 // 8 B: op x(u16) y(u16) wpn(u8) hp(u8) fuel(u8)
)

// Server -> Client (0x10..0x2F)
const (
	OpSPlayerState uint8 = 0x10 // 14 B: op slot(u8) x(u16) y(u16) vx(i16) vy(i16) aim(i16) hp(u8) state(u8)
	OpSShot        uint8 = 0x11 // 11 B: op slot(u8) wpn(u8) x(u16) y(u16) aim(i16) seed(u16)
	OpSHit         uint8 = 0x12 // 8 B: op attacker(u8) victim(u8) dmg(u8) newHP(u8) kbX(i8) kbY(i8) flags(u8)
	OpSDeath       uint8 = 0x13 // 9 B: op victim(u8) killer(u8) respawnTenths(u16) kKills(u8) vDeaths(u8) teamAScore(u8) teamBScore(u8)
	OpSRespawn     uint8 = 0x14 // 9 B: op slot(u8) x(u16) y(u16) wpn(u8) hp(u8) fuel(u8)
	OpSCrate       uint8 = 0x15 // 4 B: op crateIdx(u8) state(u8) hp(u8)
	OpSClock       uint8 = 0x16 // 6 B: op timeTenths(u16) phase(u8) teamAScore(u8) teamBScore(u8)
	OpSRoomJoined  uint8 = 0x17 // initial room snapshot + roster
	OpSPong        uint8 = 0x18 // 7 B: op clientMsec(u32) serverTick(u16)
	OpSPlayerJoin  uint8 = 0x19 // remote player joined
	OpSPlayerLeave uint8 = 0x1A // 2 B: op slot
	OpSMatchOver   uint8 = 0x1B // final scoreboard
	OpSError       uint8 = 0x1C // error message
	OpSPhaseChange uint8 = 0x1D // 4 B: op roomPhase countdownTenths(u16)
)

// Join actions
const (
	JoinActionQuickPlay    uint8 = 0
	JoinActionCreate       uint8 = 1
	JoinActionJoinCode     uint8 = 2
	JoinActionSpectateCode uint8 = 3
)

// Special slots & teams
const (
	SlotSpectator uint8 = 255
)

// Game modes
const (
	ModeFFA uint8 = 0
	ModeTDM uint8 = 1
)

// Room phases
const (
	PhaseWaiting   uint8 = 0
	PhaseCountdown uint8 = 1
	PhasePlaying   uint8 = 2
	PhaseMatchOver uint8 = 3
)

// Teams
const (
	TeamA         uint8 = 0
	TeamB         uint8 = 1
	TeamDrw       uint8 = 2
	TeamSpectator uint8 = 254
	TeamFFA       uint8 = 255
)

// State byte (inside OpCState / OpSPlayerState)
const (
	StateWpnMask   uint8 = 0x07
	StateDead      uint8 = 1 << 3
	StateBoosting  uint8 = 1 << 4
	StateReloading uint8 = 1 << 5
	StateOverheat  uint8 = 1 << 6
	StateTeamBit   uint8 = 1 << 7
)

// Crate states
const (
	CrateIntact       uint8 = 0
	CrateBrokenPickup uint8 = 1
	CrateBrokenEmpty  uint8 = 2
)

// Hit flags
const (
	HitFlagKill uint8 = 1 << 0
)

// Error codes
const (
	ErrCodeBadPacket        uint8 = 1
	ErrCodeRoomFull         uint8 = 2
	ErrCodeNotFound         uint8 = 3
	ErrCodeServerBusy       uint8 = 4
	ErrCodeRateLimit        uint8 = 5
	ErrCodeDraining         uint8 = 6
	ErrCodeAuthRequired     uint8 = 7
	ErrCodeUsernameRequired uint8 = 8
	ErrCodeSpectatorsFull   uint8 = 9
)

const (
	MaxPlayersPerRoom    = 8
	MaxSpectatorsPerRoom = 16
	MaxFrameBytes        = 512
	MaxNameLen           = 16
	MaxRoomNameLen       = 24
	MaxCodeLen           = 8
	MaxTokenLen          = 128
)
