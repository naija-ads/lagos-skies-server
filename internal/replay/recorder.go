package replay

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/naija-ads/lagos-skies-server/internal/protocol"
)

const (
	Magic          = "LSR1"
	FormatVersion  = 1
	MaxRawBytes    = 4 << 20 // 4 MiB uncompressed safety cap (~15x a full 8-min match)
	KindGamePacket = uint8(1)
	KindVoiceState = uint8(2)
)

type PlayerSnapshot struct {
	Slot   uint8   `json:"slot"`
	UserID string  `json:"user_id"`
	Name   string  `json:"name"`
	Team   uint8   `json:"team"`
	Wpn    uint8   `json:"wpn"`
	X      float32 `json:"x"`
	Y      float32 `json:"y"`
	Kills  int     `json:"kills,omitempty"`
	Deaths int     `json:"deaths,omitempty"`
	Won    bool    `json:"won,omitempty"`
}

type Header struct {
	Version     int              `json:"version"`
	MatchID     string           `json:"match_id"`
	RoomCode    string           `json:"room_code"`
	RoomName    string           `json:"room_name"`
	Mode        string           `json:"mode"`
	TimeMin     uint8            `json:"time_min"`
	KillLimit   uint8            `json:"kill_limit"`
	StartedAt   string           `json:"started_at"`
	StartedAtMs int64            `json:"started_at_ms"`
	Players     []PlayerSnapshot `json:"players"`
}

type VoiceEvent struct {
	Slot     uint8  `json:"slot"`
	UserID   string `json:"user_id,omitempty"`
	Name     string `json:"name"`
	Speaking bool   `json:"speaking"`
	Channel  string `json:"channel,omitempty"`
}

type Highlight struct {
	Kind      string `json:"kind"` // "multikill" | "clutch" | "firefight" | "voice_hype"
	StartMs   int    `json:"start_ms"`
	EndMs     int    `json:"end_ms"`
	Score     int    `json:"score"`
	FocusSlot int    `json:"focus_slot"`
	Summary   string `json:"summary"`
}

type Result struct {
	MatchID      string
	Gzipped      []byte
	RawBytes     int
	DurationMs   int
	Highlights   []Highlight
	Participants []PlayerSnapshot
}

type killLog struct {
	offsetMs   int
	killerSlot uint8
	victimSlot uint8
	killerHP   int
}

// Recorder buffers a single live online match completely in memory with zero I/O
// and produces a gzipped LSR1 stream + auto-detected highlight candidates at MatchOver.
// Owned exclusively by one Room actor goroutine (no internal mutex needed).
type Recorder struct {
	header      Header
	startedAt   time.Time
	eventsBuf   bytes.Buffer
	truncated   bool
	namesBySlot [8]string
	usersBySlot [8]string
	hpBySlot    [8]int
	seenUsers   map[string]PlayerSnapshot

	// Lightweight highlight telemetry
	kills            []killLog
	bucketScore      map[int]int // 1-second bucket -> combat intensity points
	bucketFocusSlot  map[int]int
	activeSpeakers   map[uint8]bool
	voiceOverlapSec  map[int]int // 1-second bucket -> max concurrent speakers
	voiceSpeakSec    map[int]int // 1-second bucket -> speaking transitions
}

func NewRecorder(matchID, roomCode, roomName, mode string, timeMin, killLimit uint8, startedAt time.Time, initialPlayers []PlayerSnapshot) *Recorder {
	if startedAt.IsZero() {
		startedAt = time.Now().UTC()
	}
	playersCopy := make([]PlayerSnapshot, len(initialPlayers))
	copy(playersCopy, initialPlayers)
	rec := &Recorder{
		header: Header{
			Version:     FormatVersion,
			MatchID:     matchID,
			RoomCode:    roomCode,
			RoomName:    roomName,
			Mode:        mode,
			TimeMin:     timeMin,
			KillLimit:   killLimit,
			StartedAt:   startedAt.UTC().Format(time.RFC3339),
			StartedAtMs: startedAt.UTC().UnixMilli(),
			Players:     playersCopy,
		},
		startedAt:       startedAt,
		seenUsers:       make(map[string]PlayerSnapshot, 8),
		bucketScore:     make(map[int]int, 180),
		bucketFocusSlot: make(map[int]int, 180),
		activeSpeakers:  make(map[uint8]bool, 8),
		voiceOverlapSec: make(map[int]int, 64),
		voiceSpeakSec:   make(map[int]int, 64),
	}
	rec.eventsBuf.Grow(64 * 1024)
	for i := range rec.hpBySlot {
		rec.hpBySlot[i] = 100
	}
	for _, p := range playersCopy {
		if int(p.Slot) < 8 {
			rec.namesBySlot[p.Slot] = p.Name
			rec.usersBySlot[p.Slot] = p.UserID
		}
		if p.UserID != "" {
			rec.seenUsers[p.UserID] = p
		}
	}
	return rec
}

func (r *Recorder) MatchID() string {
	if r == nil {
		return ""
	}
	return r.header.MatchID
}

func (r *Recorder) StartedAtMs() int64 {
	if r == nil {
		return 0
	}
	return r.header.StartedAtMs
}

func (r *Recorder) offsetMsAt(now time.Time) uint32 {
	ms := now.Sub(r.startedAt).Milliseconds()
	if ms < 0 {
		return 0
	}
	if ms > 0x7FFFFFFF {
		return 0x7FFFFFFF
	}
	return uint32(ms)
}

func (r *Recorder) appendRecord(offsetMs uint32, kind uint8, payload []byte) {
	if r == nil || r.truncated || len(payload) == 0 || len(payload) > 0xFFFF {
		return
	}
	need := 7 + len(payload)
	if r.eventsBuf.Len()+need > MaxRawBytes {
		r.truncated = true
		return
	}
	var hdr [7]byte
	binary.LittleEndian.PutUint32(hdr[0:4], offsetMs)
	hdr[4] = kind
	binary.LittleEndian.PutUint16(hdr[5:7], uint16(len(payload)))
	_, _ = r.eventsBuf.Write(hdr[:])
	_, _ = r.eventsBuf.Write(payload)
}

// RecordGamePacket records an outgoing server binary frame and updates combat highlight stats.
func (r *Recorder) RecordGamePacket(now time.Time, pkt []byte) {
	if r == nil || len(pkt) == 0 {
		return
	}
	off := r.offsetMsAt(now)
	r.appendRecord(off, KindGamePacket, pkt)

	sec := int(off / 1000)
	switch pkt[0] {
	case protocol.OpSPlayerState:
		if len(pkt) >= 14 {
			slot := pkt[1]
			if slot < 8 {
				r.hpBySlot[slot] = int(pkt[12])
			}
		}
	case protocol.OpSShot:
		if len(pkt) >= 3 {
			r.bucketScore[sec] += 1
			if _, ok := r.bucketFocusSlot[sec]; !ok {
				r.bucketFocusSlot[sec] = int(pkt[1])
			}
		}
	case protocol.OpSHit:
		if len(pkt) >= 8 {
			att := pkt[1]
			vic := pkt[2]
			newHP := int(pkt[4])
			if vic < 8 {
				r.hpBySlot[vic] = newHP
			}
			r.bucketScore[sec] += 4
			r.bucketFocusSlot[sec] = int(att)
		}
	case protocol.OpSDeath:
		if len(pkt) >= 9 {
			vic := pkt[1]
			kil := pkt[2]
			kHP := 100
			if kil < 8 {
				kHP = r.hpBySlot[kil]
			}
			r.kills = append(r.kills, killLog{
				offsetMs:   int(off),
				killerSlot: kil,
				victimSlot: vic,
				killerHP:   kHP,
			})
			r.bucketScore[sec] += 18
			r.bucketFocusSlot[sec] = int(kil)
		}
	case protocol.OpSRespawn:
		if len(pkt) >= 9 {
			slot := pkt[1]
			if slot < 8 {
				r.hpBySlot[slot] = int(pkt[7])
			}
		}
	}
}

// RecordPlayerJoin tracks late-joining players in participant metadata alongside the join packet.
func (r *Recorder) RecordPlayerJoin(now time.Time, p PlayerSnapshot, pkt []byte) {
	if r == nil {
		return
	}
	if int(p.Slot) < 8 {
		r.namesBySlot[p.Slot] = p.Name
		r.usersBySlot[p.Slot] = p.UserID
		r.hpBySlot[p.Slot] = 100
	}
	if p.UserID != "" {
		if _, exists := r.seenUsers[p.UserID]; !exists {
			r.seenUsers[p.UserID] = p
		}
	}
	r.RecordGamePacket(now, pkt)
}

// RecordVoiceState records a speaker talking/stopped transition for synced speaking badges & voice hype detection.
func (r *Recorder) RecordVoiceState(now time.Time, ev VoiceEvent) {
	if r == nil {
		return
	}
	off := r.offsetMsAt(now)
	b, err := json.Marshal(ev)
	if err != nil {
		return
	}
	r.appendRecord(off, KindVoiceState, b)

	sec := int(off / 1000)
	if ev.Speaking {
		r.activeSpeakers[ev.Slot] = true
		r.voiceSpeakSec[sec]++
	} else {
		delete(r.activeSpeakers, ev.Slot)
	}
	if n := len(r.activeSpeakers); n > r.voiceOverlapSec[sec] {
		r.voiceOverlapSec[sec] = n
	}
}

// Finalize encodes the full LSR1 stream to gzip and computes ranked highlight windows.
func (r *Recorder) Finalize(now time.Time, finalPlayers []PlayerSnapshot) (Result, error) {
	if r == nil {
		return Result{}, errors.New("nil recorder")
	}
	for _, fp := range finalPlayers {
		if fp.UserID != "" {
			r.seenUsers[fp.UserID] = fp
		}
	}
	participants := make([]PlayerSnapshot, 0, len(r.seenUsers))
	for _, p := range r.seenUsers {
		participants = append(participants, p)
	}
	sort.Slice(participants, func(i, j int) bool {
		if participants[i].Kills != participants[j].Kills {
			return participants[i].Kills > participants[j].Kills
		}
		return participants[i].Slot < participants[j].Slot
	})

	hdrBytes, err := json.Marshal(r.header)
	if err != nil {
		return Result{}, fmt.Errorf("marshal replay header: %w", err)
	}
	rawTotal := 4 + 4 + len(hdrBytes) + r.eventsBuf.Len()

	var gzOut bytes.Buffer
	gzOut.Grow(rawTotal / 4)
	gw, err := gzip.NewWriterLevel(&gzOut, gzip.BestSpeed)
	if err != nil {
		return Result{}, err
	}
	var prefix [8]byte
	copy(prefix[0:4], Magic)
	binary.LittleEndian.PutUint32(prefix[4:8], uint32(len(hdrBytes)))
	if _, err := gw.Write(prefix[:]); err != nil {
		return Result{}, err
	}
	if _, err := gw.Write(hdrBytes); err != nil {
		return Result{}, err
	}
	if _, err := gw.Write(r.eventsBuf.Bytes()); err != nil {
		return Result{}, err
	}
	if err := gw.Close(); err != nil {
		return Result{}, err
	}

	durMs := int(r.offsetMsAt(now))
	return Result{
		MatchID:      r.header.MatchID,
		Gzipped:      gzOut.Bytes(),
		RawBytes:     rawTotal,
		DurationMs:   durMs,
		Highlights:   r.detectHighlights(durMs),
		Participants: participants,
	}, nil
}

func (r *Recorder) slotName(slot uint8) string {
	if int(slot) < 8 && r.namesBySlot[slot] != "" {
		return r.namesBySlot[slot]
	}
	return fmt.Sprintf("Pilot %d", slot)
}

func (r *Recorder) detectHighlights(durMs int) []Highlight {
	var cands []Highlight

	// 1. Multi-kills (2+ kills by same player within 7 seconds)
	for i := 0; i < len(r.kills); i++ {
		k0 := r.kills[i]
		streak := 1
		endMs := k0.offsetMs
		for j := i + 1; j < len(r.kills); j++ {
			if r.kills[j].offsetMs-endMs > 7000 {
				break
			}
			if r.kills[j].killerSlot == k0.killerSlot {
				streak++
				endMs = r.kills[j].offsetMs
			}
		}
		if streak >= 2 {
			start := max(0, k0.offsetMs-4000)
			end := min(durMs, endMs+4000)
			cands = append(cands, Highlight{
				Kind:      "multikill",
				StartMs:   start,
				EndMs:     end,
				Score:     60 + streak*25,
				FocusSlot: int(k0.killerSlot),
				Summary:   fmt.Sprintf("%dx kill streak by %s", streak, r.slotName(k0.killerSlot)),
			})
		}
	}

	// 2. Clutch low-HP kills (killer survived with <= 25 HP)
	for _, k := range r.kills {
		if k.killerHP > 0 && k.killerHP <= 25 {
			start := max(0, k.offsetMs-6000)
			end := min(durMs, k.offsetMs+4000)
			cands = append(cands, Highlight{
				Kind:      "clutch",
				StartMs:   start,
				EndMs:     end,
				Score:     72 + (25 - k.killerHP),
				FocusSlot: int(k.killerSlot),
				Summary:   fmt.Sprintf("%s clutches %s at %d HP", r.slotName(k.killerSlot), r.slotName(k.victimSlot), k.killerHP),
			})
		}
	}

	// 3. Peak combat intensity 10-second sliding windows
	maxSec := durMs / 1000
	if maxSec < 1 {
		maxSec = 1
	}
	for s := 0; s <= maxSec; s += 2 {
		winScore := 0
		bestSlot := -1
		bestSecScore := -1
		for t := s; t < s+10 && t <= maxSec; t++ {
			sc := r.bucketScore[t]
			winScore += sc
			if sc > bestSecScore {
				bestSecScore = sc
				if sl, ok := r.bucketFocusSlot[t]; ok {
					bestSlot = sl
				}
			}
		}
		if winScore >= 24 {
			cands = append(cands, Highlight{
				Kind:      "firefight",
				StartMs:   max(0, s*1000-2000),
				EndMs:     min(durMs, (s+10)*1000+2000),
				Score:     min(95, 30+winScore),
				FocusSlot: bestSlot,
				Summary:   fmt.Sprintf("Intense firefight window (intensity %d)", winScore),
			})
		}
	}

	// 4. Voice hype / overlapping banter windows
	for s := 0; s <= maxSec; s += 3 {
		maxConc := 0
		turns := 0
		for t := s; t < s+12 && t <= maxSec; t++ {
			if r.voiceOverlapSec[t] > maxConc {
				maxConc = r.voiceOverlapSec[t]
			}
			turns += r.voiceSpeakSec[t]
		}
		if maxConc >= 2 || turns >= 4 {
			cands = append(cands, Highlight{
				Kind:      "voice_hype",
				StartMs:   max(0, s*1000-2000),
				EndMs:     min(durMs, (s+12)*1000+2000),
				Score:     55 + maxConc*15 + turns*4,
				FocusSlot: -1,
				Summary:   fmt.Sprintf("Active voice banter (%d speakers, %d exchanges)", max(1, maxConc), turns),
			})
		}
	}

	// Sort by score descending and deduplicate overlapping windows of the same kind
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].Score != cands[j].Score {
			return cands[i].Score > cands[j].Score
		}
		return cands[i].StartMs < cands[j].StartMs
	})
	selected := make([]Highlight, 0, 8)
	for _, c := range cands {
		overlap := false
		for _, kept := range selected {
			if c.Kind == kept.Kind && c.StartMs < kept.EndMs && kept.StartMs < c.EndMs {
				overlap = true
				break
			}
		}
		if !overlap {
			selected = append(selected, c)
			if len(selected) >= 8 {
				break
			}
		}
	}
	return selected
}

type DecodedRecord struct {
	OffsetMs uint32
	Kind     uint8
	Payload  []byte
}

// DecodeGzipped parses an LSR1 gzipped replay stream (used in tests and verification).
func DecodeGzipped(gzData []byte) (Header, []DecodedRecord, error) {
	gr, err := gzip.NewReader(bytes.NewReader(gzData))
	if err != nil {
		return Header{}, nil, err
	}
	defer gr.Close()
	raw, err := io.ReadAll(io.LimitReader(gr, MaxRawBytes+1024*1024))
	if err != nil {
		return Header{}, nil, err
	}
	if len(raw) < 8 || string(raw[0:4]) != Magic {
		return Header{}, nil, errors.New("invalid LSR1 magic")
	}
	hdrLen := int(binary.LittleEndian.Uint32(raw[4:8]))
	if 8+hdrLen > len(raw) {
		return Header{}, nil, errors.New("truncated LSR1 header")
	}
	var hdr Header
	if err := json.Unmarshal(raw[8:8+hdrLen], &hdr); err != nil {
		return Header{}, nil, err
	}
	pos := 8 + hdrLen
	var recs []DecodedRecord
	for pos+7 <= len(raw) {
		off := binary.LittleEndian.Uint32(raw[pos : pos+4])
		kind := raw[pos+4]
		plen := int(binary.LittleEndian.Uint16(raw[pos+5 : pos+7]))
		pos += 7
		if pos+plen > len(raw) {
			return Header{}, nil, errors.New("truncated LSR1 record")
		}
		payload := make([]byte, plen)
		copy(payload, raw[pos:pos+plen])
		pos += plen
		recs = append(recs, DecodedRecord{
			OffsetMs: off,
			Kind:     kind,
			Payload:  payload,
		})
	}
	return hdr, recs, nil
}
