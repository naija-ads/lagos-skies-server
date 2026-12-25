package protocol

import (
	"encoding/binary"
	"math"
	"testing"
)

func TestStateRelayRoundTrip(t *testing.T) {
	var raw [13]byte
	raw[0] = OpCState
	binary.LittleEndian.PutUint16(raw[1:3], QuantizePos(1312.5))
	binary.LittleEndian.PutUint16(raw[3:5], QuantizePos(704.25))
	binary.LittleEndian.PutUint16(raw[5:7], uint16(QuantizeVel(220)))
	binary.LittleEndian.PutUint16(raw[7:9], uint16(QuantizeVel(-140)))
	binary.LittleEndian.PutUint16(raw[9:11], uint16(QuantizeAim(1.25)))
	raw[11] = 85
	raw[12] = StateBoosting | 2

	st, ok := DecodeState(raw[:])
	if !ok {
		t.Fatal("DecodeState failed")
	}
	if math.Abs(float64(st.X-1312.5)) > 0.25 || st.HP != 85 || st.State != (StateBoosting|2) {
		t.Fatalf("unexpected decoded state: %+v", st)
	}
	var dst [24]byte
	rel := AppendPlayerState(dst[:0], 3, raw[:])
	if len(rel) != 14 || rel[0] != OpSPlayerState || rel[1] != 3 {
		t.Fatalf("unexpected relay frame: len=%d head=%v", len(rel), rel[:2])
	}
}

func TestJoinRoomDecode(t *testing.T) {
	b := []byte{OpCJoinRoom, JoinActionCreate, ModeTDM, 5, 25, 6, 1, 0b00000101, 2, 1}
	b = AppendString(b, "LAG7K", MaxCodeLen)
	b = AppendString(b, "Eko Clash", MaxRoomNameLen)
	b = AppendString(b, "DanfoKing", MaxNameLen)
	b = AppendString(b, "tok123", MaxTokenLen)
	msg, ok := DecodeJoinRoom(b)
	if !ok {
		t.Fatal("DecodeJoinRoom failed")
	}
	if msg.Mode != ModeTDM || msg.TimeMin != 5 || msg.KillLimit != 25 || msg.MaxPlayers != 6 || !msg.IsPrivate {
		t.Fatalf("unexpected join fields: %+v", msg)
	}
	if msg.Code != "LAG7K" || msg.RoomName != "Eko Clash" || msg.Name != "DanfoKing" || msg.Token != "tok123" {
		t.Fatalf("unexpected strings: %+v", msg)
	}
}

func BenchmarkAppendPlayerState(b *testing.B) {
	var raw [13]byte
	raw[0] = OpCState
	buf := make([]byte, 0, 32)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf = AppendPlayerState(buf, 2, raw[:])
	}
}
