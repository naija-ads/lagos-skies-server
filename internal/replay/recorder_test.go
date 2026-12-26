package replay

import (
	"testing"
	"time"

	"github.com/naija-ads/lagos-skies-server/internal/protocol"
)

func TestRecorderRoundTripAndHighlights(t *testing.T) {
	t0 := time.Date(2026, 12, 26, 15, 0, 0, 0, time.UTC)
	initial := []PlayerSnapshot{
		{Slot: 0, UserID: "u-micro", Name: "MicroMist", Team: 0, Wpn: 1, X: 256, Y: 1115},
		{Slot: 1, UserID: "u-phan", Name: "phantom", Team: 1, Wpn: 2, X: 1312, Y: 1179},
	}
	rec := NewRecorder("match-123", "5RS9H", "Lagos Arena 5RS9H", "ffa", 3, 0, t0, initial)

	// Record low HP state for MicroMist, then shots, hits, and a double kill + voice banter
	var st [14]byte
	st[0] = protocol.OpSPlayerState
	st[1] = 0  // slot 0
	st[12] = 14 // 14 HP clutch!
	rec.RecordGamePacket(t0.Add(10*time.Second), st[:])

	shot := make([]byte, 11)
	shot[0] = protocol.OpSShot
	shot[1] = 0
	for i := 0; i < 6; i++ {
		rec.RecordGamePacket(t0.Add(time.Duration(10200+i*150)*time.Millisecond), shot)
	}

	hit := protocol.AppendHit(nil, 0, 1, 35, 0, 10, -5, true)
	rec.RecordGamePacket(t0.Add(11*time.Second), hit)

	death1 := protocol.AppendDeath(nil, 1, 0, 50, 1, 1, 1, 0)
	rec.RecordGamePacket(t0.Add(11*time.Second), death1)

	death2 := protocol.AppendDeath(nil, 1, 0, 50, 2, 2, 2, 0)
	rec.RecordGamePacket(t0.Add(14*time.Second), death2)

	rec.RecordVoiceState(t0.Add(11500*time.Millisecond), VoiceEvent{Slot: 0, UserID: "u-micro", Name: "MicroMist", Speaking: true, Channel: "all"})
	rec.RecordVoiceState(t0.Add(11800*time.Millisecond), VoiceEvent{Slot: 1, UserID: "u-phan", Name: "phantom", Speaking: true, Channel: "all"})
	rec.RecordVoiceState(t0.Add(13500*time.Millisecond), VoiceEvent{Slot: 0, UserID: "u-micro", Name: "MicroMist", Speaking: false, Channel: "all"})

	res, err := rec.Finalize(t0.Add(30*time.Second), []PlayerSnapshot{
		{Slot: 0, UserID: "u-micro", Name: "MicroMist", Kills: 2, Deaths: 0, Won: true},
		{Slot: 1, UserID: "u-phan", Name: "phantom", Kills: 0, Deaths: 2, Won: false},
	})
	if err != nil {
		t.Fatalf("Finalize failed: %v", err)
	}
	if len(res.Gzipped) == 0 || res.DurationMs != 30000 {
		t.Fatalf("unexpected finalize stats: gz=%d dur=%d", len(res.Gzipped), res.DurationMs)
	}

	hdr, recs, err := DecodeGzipped(res.Gzipped)
	if err != nil {
		t.Fatalf("DecodeGzipped failed: %v", err)
	}
	if hdr.MatchID != "match-123" || hdr.RoomCode != "5RS9H" || len(hdr.Players) != 2 {
		t.Fatalf("header mismatch: %+v", hdr)
	}
	// 1 state + 6 shots + 1 hit + 2 deaths + 3 voice events = 13 records
	if len(recs) != 13 {
		t.Fatalf("expected 13 records, got %d", len(recs))
	}

	foundKinds := map[string]bool{}
	for _, h := range res.Highlights {
		foundKinds[h.Kind] = true
	}
	for _, want := range []string{"multikill", "clutch", "firefight", "voice_hype"} {
		if !foundKinds[want] {
			t.Fatalf("expected highlight kind %q in %+v", want, res.Highlights)
		}
	}
}
