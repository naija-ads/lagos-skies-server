package storage

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLocalStorePutGetAndTraversalGuard(t *testing.T) {
	st, err := NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewLocalStore: %v", err)
	}
	ctx := context.Background()
	want := []byte("hello-lsr1-replay")
	if err := st.Put(ctx, "replays/m1/replay.lsr.gz", "application/gzip", want); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, ctype, err := st.Get(ctx, "replays/m1/replay.lsr.gz")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !bytes.Equal(got, want) || ctype != "application/gzip" {
		t.Fatalf("mismatch got=%q ctype=%q", got, ctype)
	}
	if err := st.Put(ctx, "../escape.bin", "application/octet-stream", want); err == nil {
		t.Fatalf("expected traversal key to fail")
	}
}

func TestR2StoreSigV4PutAndGet(t *testing.T) {
	var savedBody []byte
	var savedCT string
	var authSeen string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authSeen = r.Header.Get("Authorization")
		if !strings.HasPrefix(authSeen, "AWS4-HMAC-SHA256 Credential=AKTEST/") {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if r.URL.Path != "/lagos-skies-replays/replays/m1/voice/c1.webm" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		switch r.Method {
		case http.MethodPut:
			savedCT = r.Header.Get("Content-Type")
			savedBody, _ = io.ReadAll(r.Body)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			w.Header().Set("Content-Type", savedCT)
			_, _ = w.Write(savedBody)
		}
	}))
	defer srv.Close()

	st, err := NewR2Store(srv.URL, "lagos-skies-replays", "AKTEST", "SKTEST")
	if err != nil {
		t.Fatalf("NewR2Store: %v", err)
	}
	ctx := context.Background()
	payload := []byte("opus-audio-bytes")
	if err := st.Put(ctx, "replays/m1/voice/c1.webm", "audio/webm", payload); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, ct, err := st.Get(ctx, "replays/m1/voice/c1.webm")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !bytes.Equal(got, payload) || ct != "audio/webm" {
		t.Fatalf("unexpected get: %q %q", got, ct)
	}
}
