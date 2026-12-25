package protocol

import (
	"encoding/binary"
	"math"
)

// QuantizePos converts arena coordinate (0..16383 px) to uint16 at 0.25 px precision.
func QuantizePos(v float32) uint16 {
	if v <= 0 {
		return 0
	}
	q := v * 4.0
	if q >= 65535.0 {
		return 65535
	}
	return uint16(q + 0.5)
}

func DequantizePos(q uint16) float32 {
	return float32(q) * 0.25
}

// QuantizeVel converts px/s velocity to int16 (1 px/s precision).
func QuantizeVel(v float32) int16 {
	if v > 32000 {
		return 32000
	}
	if v < -32000 {
		return -32000
	}
	return int16(math.Round(float64(v)))
}

func DequantizeVel(q int16) float32 {
	return float32(q)
}

// QuantizeAim wraps radians to [-PI, PI] and packs as int16 (1/10000 rad precision).
func QuantizeAim(rad float32) int16 {
	r := float64(rad)
	for r > math.Pi {
		r -= 2 * math.Pi
	}
	for r < -math.Pi {
		r += 2 * math.Pi
	}
	q := math.Round(r * 10000.0)
	if q > 31416 {
		return 31416
	}
	if q < -31416 {
		return -31416
	}
	return int16(q)
}

func DequantizeAim(q int16) float32 {
	return float32(q) * 0.0001
}

// QuantizeKB clamps knockback byte to [-127, 127] (scaled 1/4 px/s).
func QuantizeKB(v float32) int8 {
	q := math.Round(float64(v) * 0.25)
	if q > 127 {
		return 127
	}
	if q < -127 {
		return -127
	}
	return int8(q)
}

// StateMsg represents a decoded 13-byte OpCState frame.
type StateMsg struct {
	X, Y   float32
	VX, VY float32
	Aim    float32
	HP     uint8
	State  uint8
	RawX   uint16
	RawY   uint16
	RawVX  int16
	RawVY  int16
	RawAim int16
}

func DecodeState(b []byte) (StateMsg, bool) {
	if len(b) != 13 || b[0] != OpCState {
		return StateMsg{}, false
	}
	rx := binary.LittleEndian.Uint16(b[1:3])
	ry := binary.LittleEndian.Uint16(b[3:5])
	rvx := int16(binary.LittleEndian.Uint16(b[5:7]))
	rvy := int16(binary.LittleEndian.Uint16(b[7:9]))
	raim := int16(binary.LittleEndian.Uint16(b[9:11]))
	return StateMsg{
		X:      DequantizePos(rx),
		Y:      DequantizePos(ry),
		VX:     DequantizeVel(rvx),
		VY:     DequantizeVel(rvy),
		Aim:    DequantizeAim(raim),
		HP:     b[11],
		State:  b[12],
		RawX:   rx,
		RawY:   ry,
		RawVX:  rvx,
		RawVY:  rvy,
		RawAim: raim,
	}, true
}

// AppendPlayerState encodes a 14-byte OpSPlayerState relay frame directly from client bytes (zero alloc!).
func AppendPlayerState(dst []byte, slot uint8, rawClientState []byte) []byte {
	dst = dst[:0]
	dst = append(dst, OpSPlayerState, slot)
	return append(dst, rawClientState[1:13]...)
}

// JoinRoomMsg represents decoded C_JOIN_ROOM.
type JoinRoomMsg struct {
	Action     uint8
	Mode       uint8
	TimeMin    uint8
	KillLimit  uint8
	MaxPlayers uint8
	IsPrivate  bool
	WeaponMask uint8
	DefaultWpn uint8
	Overcharge bool
	Code       string
	RoomName   string
	Name       string
	Token      string
}

func DecodeJoinRoom(b []byte) (JoinRoomMsg, bool) {
	if len(b) < 14 || b[0] != OpCJoinRoom {
		return JoinRoomMsg{}, false
	}
	pos := 1
	msg := JoinRoomMsg{
		Action:     b[pos],
		Mode:       b[pos+1],
		TimeMin:    b[pos+2],
		KillLimit:  b[pos+3],
		MaxPlayers: b[pos+4],
		IsPrivate:  b[pos+5] != 0,
		WeaponMask: b[pos+6] | 0x01,
		DefaultWpn: b[pos+7],
		Overcharge: b[pos+8] != 0,
	}
	pos += 9

	readStr := func(maxLen int) (string, bool) {
		if pos >= len(b) {
			return "", false
		}
		n := int(b[pos])
		pos++
		if n > maxLen || pos+n > len(b) {
			return "", false
		}
		s := string(b[pos : pos+n])
		pos += n
		return s, true
	}

	var ok bool
	if msg.Code, ok = readStr(MaxCodeLen); !ok {
		return JoinRoomMsg{}, false
	}
	if msg.RoomName, ok = readStr(MaxRoomNameLen); !ok {
		return JoinRoomMsg{}, false
	}
	if msg.Name, ok = readStr(MaxNameLen); !ok {
		return JoinRoomMsg{}, false
	}
	if msg.Token, ok = readStr(MaxTokenLen); !ok {
		return JoinRoomMsg{}, false
	}
	if msg.DefaultWpn > 5 || (msg.WeaponMask&(1<<msg.DefaultWpn)) == 0 {
		msg.DefaultWpn = 0
	}
	return msg, true
}

func AppendString(dst []byte, s string, maxLen int) []byte {
	if len(s) > maxLen {
		s = s[:maxLen]
	}
	dst = append(dst, uint8(len(s)))
	return append(dst, s...)
}

// AppendShotRelay encodes an 11-byte OpSShot relay directly from a 10-byte OpCShot frame (zero alloc!).
func AppendShotRelay(dst []byte, slot uint8, rawClientShot []byte) []byte {
	dst = dst[:0]
	dst = append(dst, OpSShot, slot)
	return append(dst, rawClientShot[1:10]...)
}

func AppendHit(dst []byte, attacker, victim, dmg, newHP uint8, kbX, kbY int8, isKill bool) []byte {
	dst = dst[:0]
	var flags uint8
	if isKill {
		flags |= HitFlagKill
	}
	return append(dst, OpSHit, attacker, victim, dmg, newHP, byte(kbX), byte(kbY), flags)
}

func AppendDeath(dst []byte, victim, killer uint8, respawnTenths uint16, kKills, vDeaths, teamAScore, teamBScore uint8) []byte {
	dst = dst[:0]
	dst = append(dst, OpSDeath, victim, killer)
	dst = binary.LittleEndian.AppendUint16(dst, respawnTenths)
	return append(dst, kKills, vDeaths, teamAScore, teamBScore)
}

func AppendRespawn(dst []byte, slot uint8, x, y float32, wpn, hp, fuel uint8) []byte {
	dst = dst[:0]
	dst = append(dst, OpSRespawn, slot)
	dst = binary.LittleEndian.AppendUint16(dst, QuantizePos(x))
	dst = binary.LittleEndian.AppendUint16(dst, QuantizePos(y))
	return append(dst, wpn, hp, fuel)
}

func AppendRespawnRelay(dst []byte, slot uint8, rawClientRespawn []byte) []byte {
	dst = dst[:0]
	dst = append(dst, OpSRespawn, slot)
	return append(dst, rawClientRespawn[1:8]...)
}

func AppendCrate(dst []byte, idx, state, hp uint8) []byte {
	dst = dst[:0]
	return append(dst, OpSCrate, idx, state, hp)
}

func AppendClock(dst []byte, timeTenths uint16, phase, teamAScore, teamBScore uint8) []byte {
	dst = dst[:0]
	dst = append(dst, OpSClock)
	dst = binary.LittleEndian.AppendUint16(dst, timeTenths)
	return append(dst, phase, teamAScore, teamBScore)
}

func AppendPong(dst []byte, clientMsec uint32, serverTick uint16) []byte {
	dst = dst[:0]
	dst = append(dst, OpSPong)
	dst = binary.LittleEndian.AppendUint32(dst, clientMsec)
	dst = binary.LittleEndian.AppendUint16(dst, serverTick)
	return dst
}

func AppendPlayerJoin(dst []byte, slot, team, wpn uint8, x, y float32, name string) []byte {
	dst = dst[:0]
	dst = append(dst, OpSPlayerJoin, slot, team, wpn)
	dst = binary.LittleEndian.AppendUint16(dst, QuantizePos(x))
	dst = binary.LittleEndian.AppendUint16(dst, QuantizePos(y))
	return AppendString(dst, name, MaxNameLen)
}

func AppendPlayerLeave(dst []byte, slot uint8) []byte {
	dst = dst[:0]
	return append(dst, OpSPlayerLeave, slot)
}

func AppendPhaseChange(dst []byte, phase uint8, countdownTenths uint16) []byte {
	dst = dst[:0]
	dst = append(dst, OpSPhaseChange, phase)
	return binary.LittleEndian.AppendUint16(dst, countdownTenths)
}

func AppendError(dst []byte, code uint8, msg string) []byte {
	dst = dst[:0]
	dst = append(dst, OpSError, code)
	return AppendString(dst, msg, 120)
}
