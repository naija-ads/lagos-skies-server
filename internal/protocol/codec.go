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

// InputMsg represents decoded C_INPUT (8 bytes).
type InputMsg struct {
	Seq       uint16
	MoveX     float32 // -1..1
	Jet       float32 // 0..1
	AimRad    float32
	Fire      bool
	Reload    bool
	AdPaused  bool
	WeaponIdx uint8
}

func DecodeInput(b []byte) (InputMsg, bool) {
	if len(b) != 8 || b[0] != OpCInput {
		return InputMsg{}, false
	}
	flags := b[7]
	mx := float32(int8(b[3])) / 127.0
	if mx < -1 {
		mx = -1
	} else if mx > 1 {
		mx = 1
	}
	wIdx := (flags & InputWpnMask) >> InputWpnShift
	if wIdx > 5 {
		wIdx = 0
	}
	return InputMsg{
		Seq:       binary.LittleEndian.Uint16(b[1:3]),
		MoveX:     mx,
		Jet:       float32(b[4]) / 255.0,
		AimRad:    DequantizeAim(int16(binary.LittleEndian.Uint16(b[5:7]))),
		Fire:      (flags & InputFire) != 0,
		Reload:    (flags & InputReload) != 0,
		AdPaused:  (flags & InputAdPaused) != 0,
		WeaponIdx: wIdx,
	}, true
}

func EncodeInput(dst []byte, msg InputMsg) []byte {
	dst = dst[:0]
	mx := int(math.Round(float64(msg.MoveX) * 127.0))
	if mx < -127 {
		mx = -127
	} else if mx > 127 {
		mx = 127
	}
	jet := int(math.Round(float64(msg.Jet) * 255.0))
	if jet < 0 {
		jet = 0
	} else if jet > 255 {
		jet = 255
	}
	var flags uint8
	if msg.Fire {
		flags |= InputFire
	}
	if msg.Reload {
		flags |= InputReload
	}
	if msg.AdPaused {
		flags |= InputAdPaused
	}
	flags |= (msg.WeaponIdx & 0x07) << InputWpnShift

	dst = append(dst, OpCInput)
	dst = binary.LittleEndian.AppendUint16(dst, msg.Seq)
	dst = append(dst, byte(int8(mx)), byte(uint8(jet)))
	dst = binary.LittleEndian.AppendUint16(dst, uint16(QuantizeAim(msg.AimRad)))
	dst = append(dst, flags)
	return dst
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
		WeaponMask: b[pos+6] | 0x01, // starter SMG always owned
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

// SnapState packs a player's quantized state for delta comparison & encoding (zero alloc).
type SnapState struct {
	PosX     uint16
	PosY     uint16
	VelX     int16
	VelY     int16
	Aim      int16
	HP       uint8
	Fuel     uint8
	State    uint8
}

func (s *SnapState) DiffMask(prev *SnapState, full bool) uint8 {
	if full {
		return DirtyPos | DirtyVel | DirtyAim | DirtyVitals
	}
	var m uint8
	if s.PosX != prev.PosX || s.PosY != prev.PosY {
		m |= DirtyPos
	}
	if s.VelX != prev.VelX || s.VelY != prev.VelY {
		m |= DirtyVel
	}
	if s.Aim != prev.Aim {
		m |= DirtyAim
	}
	if s.HP != prev.HP || s.Fuel != prev.Fuel || s.State != prev.State {
		m |= DirtyVitals
	}
	return m
}

func AppendSnapshotHeader(dst []byte, tick, ackSeq, timeTenths uint16, phase, teamAScore, teamBScore uint8) []byte {
	dst = dst[:0]
	dst = append(dst, OpSSnapshot)
	dst = binary.LittleEndian.AppendUint16(dst, tick)
	dst = binary.LittleEndian.AppendUint16(dst, ackSeq)
	dst = binary.LittleEndian.AppendUint16(dst, timeTenths)
	dst = append(dst, phase, teamAScore, teamBScore, 0) // last byte = player count (patched)
	return dst
}

// AppendPlayerDelta appends a single dirty player record with zero heap allocations.
func AppendPlayerDelta(dst []byte, slot, mask uint8, st *SnapState) []byte {
	dst = append(dst, slot, mask)
	if (mask & DirtyPos) != 0 {
		dst = binary.LittleEndian.AppendUint16(dst, st.PosX)
		dst = binary.LittleEndian.AppendUint16(dst, st.PosY)
	}
	if (mask & DirtyVel) != 0 {
		dst = binary.LittleEndian.AppendUint16(dst, uint16(st.VelX))
		dst = binary.LittleEndian.AppendUint16(dst, uint16(st.VelY))
	}
	if (mask & DirtyAim) != 0 {
		dst = binary.LittleEndian.AppendUint16(dst, uint16(st.Aim))
	}
	if (mask & DirtyVitals) != 0 {
		dst = append(dst, st.HP, st.Fuel, st.State)
	}
	return dst
}

func AppendShot(dst []byte, slot, wpn uint8, x, y float32, aim float32, seed uint16) []byte {
	dst = dst[:0]
	dst = append(dst, OpSShot, slot, wpn)
	dst = binary.LittleEndian.AppendUint16(dst, QuantizePos(x))
	dst = binary.LittleEndian.AppendUint16(dst, QuantizePos(y))
	dst = binary.LittleEndian.AppendUint16(dst, uint16(QuantizeAim(aim)))
	dst = binary.LittleEndian.AppendUint16(dst, seed)
	return dst
}

func AppendHit(dst []byte, attacker, victim, dmg, newHP uint8, kbX, kbY float32, isKill bool) []byte {
	dst = dst[:0]
	var flags uint8
	if isKill {
		flags |= HitFlagKill
	}
	return append(dst, OpSHit, attacker, victim, dmg, newHP, byte(QuantizeKB(kbX)), byte(QuantizeKB(kbY)), flags)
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

func AppendCrate(dst []byte, idx, state, hp uint8) []byte {
	dst = dst[:0]
	return append(dst, OpSCrate, idx, state, hp)
}

func AppendHeal(dst []byte, slot, amount, newHP uint8) []byte {
	dst = dst[:0]
	return append(dst, OpSHeal, slot, amount, newHP)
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
