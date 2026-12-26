package netws

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/naija-ads/lagos-skies-server/internal/d1"
	"github.com/naija-ads/lagos-skies-server/internal/room"
	"github.com/naija-ads/lagos-skies-server/internal/storage"
)

const (
	MaxVoiceBundleBytes = 12 << 20 // 12 MiB max single match-end voice dump per player
	MaxVoiceClipBytes   = 2 << 20  // 2 MiB max per spoken utterance
	MaxVoiceClipsPerReq = 80
	RecentMatchTTL      = 6 * time.Minute
)

type finishedMatchAuth struct {
	participants map[string]bool
	expiresAt    time.Time
}

func (s *Server) HandleMatchLifecycle(ev room.MatchLifecycleEvent) {
	if ev.Finished && ev.MatchID != "" {
		pMap := make(map[string]bool, len(ev.Participants))
		for _, uid := range ev.Participants {
			if uid != "" {
				pMap[uid] = true
			}
		}
		now := time.Now()
		s.muFinished.Lock()
		for id, entry := range s.recentFinished {
			if now.After(entry.expiresAt) {
				delete(s.recentFinished, id)
			}
		}
		s.recentFinished[ev.MatchID] = finishedMatchAuth{
			participants: pMap,
			expiresAt:    now.Add(RecentMatchTTL),
		}
		s.muFinished.Unlock()
	}
	if s.voice != nil {
		s.voice.notifyMatchRecording(ev.RoomCode, ev.MatchID, ev.StartedAtMs, ev.Active, ev.Finished)
	}
}

func (s *Server) isMatchParticipant(ctx context.Context, matchID, userID string) bool {
	if matchID == "" || userID == "" {
		return false
	}
	now := time.Now()
	s.muFinished.Lock()
	entry, ok := s.recentFinished[matchID]
	if ok && now.After(entry.expiresAt) {
		delete(s.recentFinished, matchID)
		ok = false
	}
	s.muFinished.Unlock()
	if ok {
		return entry.participants[userID]
	}
	if s.Store == nil {
		return false
	}
	rec, _, err := s.Store.GetMatch(ctx, matchID)
	if err != nil {
		return false
	}
	var players []struct {
		UserID string `json:"user_id"`
	}
	if err := json.Unmarshal(rec.Players, &players); err != nil {
		return false
	}
	for _, p := range players {
		if p.UserID == userID {
			return true
		}
	}
	return false
}

func (s *Server) checkAdminAuth(w http.ResponseWriter, r *http.Request) bool {
	if strings.TrimSpace(s.AdminToken) == "" {
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "ADMIN_TOKEN not configured"})
		return false
	}
	if r.Header.Get("Authorization") != "Bearer "+s.AdminToken {
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "unauthorized"})
		return false
	}
	return true
}

func audioExtForMime(mime string) (string, string) {
	low := strings.ToLower(strings.TrimSpace(mime))
	switch {
	case strings.HasPrefix(low, "audio/ogg"):
		return ".ogg", "audio/ogg"
	case strings.HasPrefix(low, "audio/mp4"), strings.HasPrefix(low, "audio/x-m4a"), strings.HasPrefix(low, "audio/aac"):
		return ".m4a", "audio/mp4"
	case strings.HasPrefix(low, "audio/mpeg"), strings.HasPrefix(low, "audio/mp3"):
		return ".mp3", "audio/mpeg"
	case strings.HasPrefix(low, "audio/wav"), strings.HasPrefix(low, "audio/x-wav"):
		return ".wav", "audio/wav"
	default:
		return ".webm", "audio/webm"
	}
}

// HandleReplays serves:
//   - GET  /api/v1/replays                              (admin: list finished matches)
//   - GET  /api/v1/replays/{match_id}                   (admin: match detail + voice clips)
//   - GET  /api/v1/replays/{match_id}/blob              (admin: download replay.lsr.gz)
//   - GET  /api/v1/replays/{match_id}/voice/{clip_id}   (admin: download voice clip audio)
//   - POST /api/v1/replays/{match_id}/voice-bundle      (player: single match-end voice dump)
func (s *Server) HandleReplays(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/api/v1/replays")
	trimmed = strings.Trim(trimmed, "/")

	// List ended matches
	if trimmed == "" {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "method not allowed"})
			return
		}
		if !s.checkAdminAuth(w, r) {
			return
		}
		if s.Store == nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "store unavailable"})
			return
		}
		limit := 20
		if q := strings.TrimSpace(r.URL.Query().Get("limit")); q != "" {
			if n, err := strconv.Atoi(q); err == nil && n > 0 && n <= 100 {
				limit = n
			}
		}
		matches, err := s.Store.ListMatches(r.Context(), limit)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": err.Error()})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"matches": matches})
		return
	}

	parts := strings.Split(trimmed, "/")
	matchID := strings.TrimSpace(parts[0])
	if matchID == "" || strings.Contains(matchID, "..") {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "invalid match_id"})
		return
	}

	// Player match-end bundled voice upload: POST /api/v1/replays/{match_id}/voice-bundle
	if len(parts) == 2 && parts[1] == "voice-bundle" {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "method not allowed"})
			return
		}
		s.handleVoiceBundleUpload(w, r, matchID)
		return
	}

	// All remaining endpoints are admin-only reads
	if r.Method != http.MethodGet {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusMethodNotAllowed)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "method not allowed"})
		return
	}
	if !s.checkAdminAuth(w, r) {
		return
	}
	if s.Store == nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "store unavailable"})
		return
	}

	// GET /api/v1/replays/{match_id}
	if len(parts) == 1 {
		w.Header().Set("Content-Type", "application/json")
		m, clips, err := s.Store.GetMatch(r.Context(), matchID)
		if err != nil {
			if errors.Is(err, d1.ErrNotFound) {
				w.WriteHeader(http.StatusNotFound)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": "match not found"})
				return
			}
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": err.Error()})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"match": m, "voice_clips": clips})
		return
	}

	// GET /api/v1/replays/{match_id}/blob
	if len(parts) == 2 && parts[1] == "blob" {
		if s.Blobs == nil {
			http.Error(w, "blob store unavailable", http.StatusServiceUnavailable)
			return
		}
		m, _, err := s.Store.GetMatch(r.Context(), matchID)
		if err != nil || m.ReplayKey == "" {
			http.Error(w, "replay not found", http.StatusNotFound)
			return
		}
		data, ctype, err := s.Blobs.Get(r.Context(), m.ReplayKey)
		if err != nil {
			if errors.Is(err, storage.ErrNotFound) {
				http.Error(w, "replay blob missing", http.StatusNotFound)
				return
			}
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if ctype == "" {
			ctype = "application/gzip"
		}
		w.Header().Set("Content-Type", ctype)
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		_, _ = w.Write(data)
		return
	}

	// GET /api/v1/replays/{match_id}/voice/{clip_id}
	if len(parts) == 3 && parts[1] == "voice" {
		if s.Blobs == nil {
			http.Error(w, "blob store unavailable", http.StatusServiceUnavailable)
			return
		}
		clipID := strings.TrimSpace(parts[2])
		_, clips, err := s.Store.GetMatch(r.Context(), matchID)
		if err != nil {
			http.Error(w, "match not found", http.StatusNotFound)
			return
		}
		var found *d1.VoiceClipRecord
		for i := range clips {
			if clips[i].ID == clipID {
				found = &clips[i]
				break
			}
		}
		if found == nil || found.StorageKey == "" {
			http.Error(w, "voice clip not found", http.StatusNotFound)
			return
		}
		data, ctype, err := s.Blobs.Get(r.Context(), found.StorageKey)
		if err != nil {
			if errors.Is(err, storage.ErrNotFound) {
				http.Error(w, "voice blob missing", http.StatusNotFound)
				return
			}
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if found.MimeType != "" {
			ctype = found.MimeType
		}
		if ctype == "" {
			ctype = "audio/webm"
		}
		w.Header().Set("Content-Type", ctype)
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		_, _ = w.Write(data)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusNotFound)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": "not found"})
}

type voiceBundleManifestItem struct {
	Idx        int    `json:"idx"`
	StartMs    int    `json:"start_ms"`
	DurationMs int    `json:"duration_ms"`
	Slot       int    `json:"slot"`
	Team       int    `json:"team"`
	Channel    string `json:"channel"`
	MimeType   string `json:"mime_type"`
}

func (s *Server) handleVoiceBundleUpload(w http.ResponseWriter, r *http.Request, matchID string) {
	if s.Auth == nil || s.Store == nil || s.Blobs == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "replay storage unavailable"})
		return
	}
	authHdr := r.Header.Get("Authorization")
	token := ""
	if strings.HasPrefix(strings.ToLower(authHdr), "bearer ") {
		token = strings.TrimSpace(authHdr[7:])
	}
	if token == "" {
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "sign in required"})
		return
	}
	u, err := s.Auth.AuthenticateToken(r.Context(), token)
	if err != nil || u.ID == "" {
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "invalid session"})
		return
	}
	if !s.isMatchParticipant(r.Context(), matchID, u.ID) {
		w.WriteHeader(http.StatusForbidden)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "user did not participate in finished match"})
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, MaxVoiceBundleBytes)
	if err := r.ParseMultipartForm(MaxVoiceBundleBytes); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "invalid multipart voice bundle"})
		return
	}
	defer func() {
		if r.MultipartForm != nil {
			_ = r.MultipartForm.RemoveAll()
		}
	}()

	manifestRaw := strings.TrimSpace(r.FormValue("manifest"))
	if manifestRaw == "" {
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "missing manifest"})
		return
	}
	var items []voiceBundleManifestItem
	if err := json.Unmarshal([]byte(manifestRaw), &items); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "invalid manifest JSON"})
		return
	}
	if len(items) == 0 {
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "saved": 0})
		return
	}
	if len(items) > MaxVoiceClipsPerReq {
		items = items[:MaxVoiceClipsPerReq]
	}

	nowStr := time.Now().UTC().Format(time.RFC3339)
	records := make([]d1.VoiceClipRecord, 0, len(items))
	for _, it := range items {
		fieldName := "clip_" + strconv.Itoa(it.Idx)
		file, _, fErr := r.FormFile(fieldName)
		if fErr != nil {
			continue
		}
		data, rErr := io.ReadAll(io.LimitReader(file, MaxVoiceClipBytes+1))
		_ = file.Close()
		if rErr != nil || len(data) == 0 || len(data) > MaxVoiceClipBytes {
			continue
		}
		ext, normMime := audioExtForMime(it.MimeType)
		clipID := uuid.NewString()
		storageKey := "replays/" + matchID + "/voice/" + clipID + ext
		if pErr := s.Blobs.Put(r.Context(), storageKey, normMime, data); pErr != nil {
			log.Printf("[replay] voice clip upload %s failed: %v", storageKey, pErr)
			continue
		}
		startMs := it.StartMs
		if startMs < 0 {
			startMs = 0
		}
		durMs := it.DurationMs
		if durMs < 100 {
			durMs = 100
		}
		if durMs > 120000 {
			durMs = 120000
		}
		records = append(records, d1.VoiceClipRecord{
			ID:         clipID,
			MatchID:    matchID,
			UserID:     u.ID,
			Username:   u.Username,
			Slot:       it.Slot,
			Team:       it.Team,
			Channel:    sanitizeVoiceChannel(it.Channel),
			StartMs:    startMs,
			DurationMs: durMs,
			MimeType:   normMime,
			StorageKey: storageKey,
			SizeBytes:  len(data),
			CreatedAt:  nowStr,
		})
	}

	if len(records) > 0 {
		if err := s.Store.SaveVoiceClips(r.Context(), matchID, records); err != nil {
			log.Printf("[replay] save voice metadata for %s failed: %v", matchID, err)
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "failed to save voice metadata"})
			return
		}
	}
	log.Printf("[replay] saved %d voice clips from %s for match %s", len(records), u.Username, matchID)
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "saved": len(records)})
}
