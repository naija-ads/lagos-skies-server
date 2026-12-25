package protocol

import (
	"math"
	"testing"
)

func TestInputRoundTrip(t *testing.T) {
	in := InputMsg{
		Seq:       12345,
		MoveX:     -0.75,
		Jet:       0.6,
		AimRad:    1.2345,
		Fire:      true,
		Reload:    false,
		AdPaused:  true,
		WeaponIdx: 4,
	}
	var buf [16]byte
	encoded := EncodeInput(buf[:0], in)
	if len(encoded) != 8 {
		t.Fatalf("expected 8 bytes, got %d", len(encoded))
	}
	out, ok := DecodeInput(encoded)
	if !ok {
		t.Fatal("DecodeInput failed")
	}
	if out.Seq != in.Seq || out.Fire != in.Fire || out.Reload != in.Reload || out.AdPaused != in.AdPaused || out.WeaponIdx != in.WeaponIdx {
		t.Fatalf("mismatch: got %+v want %+v", out, in)
	}
	if math.Abs(float64(out.MoveX-in.MoveX)) > 0.02 {
		t.Fatalf("moveX drift: got %v want %v", out.MoveX, in.MoveX)
	}
	if math.Abs(float64(out.AimRad-in.AimRad)) > 0.001 {
		t.Fatalf("aim drift: got %v want %v", out.AimRad, in.AimRad)
	}
}

func TestPosQuantization(t *testing.T) {
	for _, v := range []float32{0, 128.25, 1312.5, 2624.0} {
		q := QuantizePos(v)
		got := DequantizePos(q)
		if math.Abs(float64(got-v)) > 0.25 {
			t.Fatalf("pos %v -> %v", v, got)
		}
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

func BenchmarkAppendPlayerDelta(b *testing.B) {
	st := SnapState{PosX: 4000, PosY: 3200, VelX: 120, VelY: -80, Aim: 1234, HP: 90, Fuel: 75, State: 0x12}
	buf := make([]byte, 0, 256)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf = buf[:0]
		buf = AppendPlayerDelta(buf, 3, DirtyPos|DirtyVel|DirtyAim|DirtyVitals, &st)
	}
}
