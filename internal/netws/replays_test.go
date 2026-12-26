package netws

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/naija-ads/lagos-skies-server/internal/auth"
	"github.com/naija-ads/lagos-skies-server/internal/d1"
	"github.com/naija-ads/lagos-skies-server/internal/matchmaker"
	"github.com/naija-ads/lagos-skies-server/internal/metrics"
	"github.com/naija-ads/lagos-skies-server/internal/room"
	"github.com/naija-ads/lagos-skies-server/internal/sim"
	"github.com/naija-ads/lagos-skies-server/internal/storage"
)

func TestVoiceBundleUploadAndAdminReplayFetch(t *testing.T) {
	store := d1.NewMemoryStore()
	blobs, err := storage.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewLocalStore: %v", err)
	}
	tracker := metrics.NewTracker(1800)
	defer tracker.Stop()
	mm := matchmaker.NewManager(sim.NewLagosArena(), store, tracker, 10, 50)
	defer mm.StopAll()

	authHandler := &auth.Handler{Store: store}
	srv := NewServer(mm, authHandler, tracker, []string{"*"})
	defer srv.Close()
	srv.ConfigureReplays(store, blobs, "secret-admin-tok")

	// Sign in a player via MemoryStore with known session token
	rawToken := "player-session-token-123"
	sum := sha256.Sum256([]byte(rawToken))
	tokHash := hex.EncodeToString(sum[:])
	u, err := store.SignInGoogle(context.Background(), "sub-1", "micro@test.dev", "MicroMist", 20, 0, []string{"smg"}, "smg", []string{"starter"}, "starter", tokHash, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatalf("SignInGoogle: %v", err)
	}

	// Simulate a finished match recorded in D1 + R2 + recentFinished registry
	matchID := "match-uuid-001"
	replayPayload := []byte("fake-gzipped-lsr1")
	if err := blobs.Put(context.Background(), "replays/"+matchID+"/replay.lsr.gz", "application/gzip", replayPayload); err != nil {
		t.Fatalf("Put replay: %v", err)
	}
	if err := store.RecordMatch(context.Background(), d1.MatchSummary{
		ID:          matchID,
		RoomCode:    "LAG01",
		RoomName:    "Lagos Arena LAG01",
		Mode:        "ffa",
		WinnerName:  "MicroMist",
		DurationSec: 180,
		PlayerCount: 2,
		ReplayKey:   "replays/" + matchID + "/replay.lsr.gz",
		ReplayBytes: len(replayPayload),
		PlayersJSON: `[{"slot":0,"user_id":"` + u.ID + `","name":"MicroMist","kills":8,"deaths":2}]`,
	}); err != nil {
		t.Fatalf("RecordMatch: %v", err)
	}
	srv.HandleMatchLifecycle(room.MatchLifecycleEvent{
		RoomCode:     "LAG01",
		MatchID:      matchID,
		Active:       false,
		Finished:     true,
		Participants: []string{u.ID},
	})

	// 1. Player uploads bundled voice clips at MatchOver
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	manifest := `[{"idx":0,"start_ms":12500,"duration_ms":3100,"slot":0,"team":0,"channel":"all","mime_type":"audio/webm;codecs=opus"}]`
	_ = mw.WriteField("manifest", manifest)
	fw, _ := mw.CreateFormFile("clip_0", "clip_0.webm")
	wantAudio := []byte("OggS-fake-opus-voice-clip")
	_, _ = fw.Write(wantAudio)
	_ = mw.Close()

	req := httptest.NewRequest(http.MethodPost, "/api/v1/replays/"+matchID+"/voice-bundle", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("Authorization", "Bearer "+rawToken)
	rec := httptest.NewRecorder()
	srv.HandleReplays(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("voice-bundle HTTP %d: %s", rec.Code, rec.Body.String())
	}

	// 2. Unauthorized admin list is rejected
	unauth := httptest.NewRecorder()
	srv.HandleReplays(unauth, httptest.NewRequest(http.MethodGet, "/api/v1/replays", nil))
	if unauth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without admin token, got %d", unauth.Code)
	}

	// 3. Admin lists finished matches and sees voice_clip_count=1
	listReq := httptest.NewRequest(http.MethodGet, "/api/v1/replays?limit=10", nil)
	listReq.Header.Set("Authorization", "Bearer secret-admin-tok")
	listRec := httptest.NewRecorder()
	srv.HandleReplays(listRec, listReq)
	if listRec.Code != http.StatusOK {
		t.Fatalf("list HTTP %d: %s", listRec.Code, listRec.Body.String())
	}
	var listResp struct {
		Matches []d1.MatchRecord `json:"matches"`
	}
	if err := json.Unmarshal(listRec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	if len(listResp.Matches) != 1 || listResp.Matches[0].VoiceClipCount != 1 || !listResp.Matches[0].HasReplay {
		t.Fatalf("unexpected list matches: %+v", listResp.Matches)
	}

	// 4. Admin fetches match detail + downloads replay blob + downloads voice audio clip
	detReq := httptest.NewRequest(http.MethodGet, "/api/v1/replays/"+matchID, nil)
	detReq.Header.Set("Authorization", "Bearer secret-admin-tok")
	detRec := httptest.NewRecorder()
	srv.HandleReplays(detRec, detReq)
	if detRec.Code != http.StatusOK {
		t.Fatalf("detail HTTP %d", detRec.Code)
	}
	var detResp struct {
		Match      d1.MatchRecord       `json:"match"`
		VoiceClips []d1.VoiceClipRecord `json:"voice_clips"`
	}
	if err := json.Unmarshal(detRec.Body.Bytes(), &detResp); err != nil || len(detResp.VoiceClips) != 1 {
		t.Fatalf("unexpected detail: %+v err=%v", detResp, err)
	}

	blobReq := httptest.NewRequest(http.MethodGet, "/api/v1/replays/"+matchID+"/blob", nil)
	blobReq.Header.Set("Authorization", "Bearer secret-admin-tok")
	blobRec := httptest.NewRecorder()
	srv.HandleReplays(blobRec, blobReq)
	if blobRec.Code != http.StatusOK || !bytes.Equal(blobRec.Body.Bytes(), replayPayload) {
		t.Fatalf("blob mismatch HTTP %d", blobRec.Code)
	}

	clipReq := httptest.NewRequest(http.MethodGet, "/api/v1/replays/"+matchID+"/voice/"+detResp.VoiceClips[0].ID, nil)
	clipReq.Header.Set("Authorization", "Bearer secret-admin-tok")
	clipRec := httptest.NewRecorder()
	srv.HandleReplays(clipRec, clipReq)
	if clipRec.Code != http.StatusOK || !bytes.Equal(clipRec.Body.Bytes(), wantAudio) {
		t.Fatalf("voice clip mismatch HTTP %d", clipRec.Code)
	}
}
