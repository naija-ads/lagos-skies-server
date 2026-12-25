package protocol

// Wire opcodes — little-endian binary WebSocket frames (opcode 0x02).
// Client -> Server (0x01..0x0F)
const (
	OpCInput      uint8 = 0x01 // 8 B: op seq(u16) moveX(i8) jet(u8) aim(i16) flags(u8)
	OpCPing       uint8 = 0x02 // 5 B: op clientMsec(u32)
	OpCRespawnNow uint8 = 0x03 // 1 B: op
	OpCJoinRoom   uint8 = 0x04 // var: action mode timeMin killLimit maxPlayers isPrivate wpnMask defWpn overcharge code roomName name token
	OpCPlayAgain  uint8 = 0x05 // 4 B: op overcharge wpnMask defWpn
	OpCSwitchTeam uint8 = 0x06 // 2 B: op team
)

// Server -> Client (0x10..0x2F)
const (
	OpSSnapshot    uint8 = 0x10 // delta-compressed world state
	OpSShot        uint8 = 0x11 // 11 B: op slot wpn x(u16) y(u16) aim(i16) seed(u16)
	OpSHit         uint8 = 0x12 // 8 B: op attacker victim dmg newHP kbX(i8) kbY(i8) flags
	OpSDeath       uint8 = 0x13 // 9 B: op victim killer respawnTenths(u16) kKills vDeaths teamAScore teamBScore
	OpSRespawn     uint8 = 0x14 // 9 B: op slot x(u16) y(u16) wpn hp fuel
	OpSCrate       uint8 = 0x15 // 4 B: op crateIdx state hp
	OpSHeal        uint8 = 0x16 // 4 B: op slot amount newHP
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
	JoinActionQuickPlay uint8 = 0
	JoinActionCreate    uint8 = 1
	JoinActionJoinCode  uint8 = 2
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
	TeamA   uint8 = 0
	TeamB   uint8 = 1
	TeamFFA uint8 = 255
	TeamDrw uint8 = 2
)

// Input flags
const (
	InputFire     uint8 = 1 << 0
	InputReload   uint8 = 1 << 1
	InputAdPaused uint8 = 1 << 2
	InputWpnShift uint8 = 3
	InputWpnMask  uint8 = 0x07 << 3
)

// Snapshot dirty bitmask
const (
	DirtyPos    uint8 = 1 << 0
	DirtyVel    uint8 = 1 << 1
	DirtyAim    uint8 = 1 << 2
	DirtyVitals uint8 = 1 << 3
)

// Snapshot state byte (inside DirtyVitals)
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
	ErrCodeBadPacket  uint8 = 1
	ErrCodeRoomFull   uint8 = 2
	ErrCodeNotFound   uint8 = 3
	ErrCodeServerBusy uint8 = 4
	ErrCodeRateLimit  uint8 = 5
	ErrCodeDraining   uint8 = 6
)

const (
	MaxPlayersPerRoom = 8
	MaxFrameBytes     = 512
	MaxNameLen        = 16
	MaxRoomNameLen    = 24
	MaxCodeLen        = 8
	MaxTokenLen       = 128
)
