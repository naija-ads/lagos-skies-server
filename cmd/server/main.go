package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/naija-ads/lagos-skies-server/internal/auth"
	"github.com/naija-ads/lagos-skies-server/internal/d1"
	"github.com/naija-ads/lagos-skies-server/internal/matchmaker"
	"github.com/naija-ads/lagos-skies-server/internal/metrics"
	"github.com/naija-ads/lagos-skies-server/internal/netws"
	"github.com/naija-ads/lagos-skies-server/internal/sim"
	"github.com/naija-ads/lagos-skies-server/internal/storage"
)

func envInt(key string, fallback int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return fallback
}

func envList(key, fallback string) []string {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		raw = fallback
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func withCORS(allowed []string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if origin != "" {
			allow := false
			for _, a := range allowed {
				if a == "*" || strings.EqualFold(a, origin) {
					allow = true
					break
				}
			}
			if allow || strings.HasPrefix(origin, "http://localhost") || strings.HasPrefix(origin, "http://127.0.0.1") {
				w.Header().Set("Access-Control-Allow-Origin", origin)
				w.Header().Set("Vary", "Origin")
				w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
				w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
			}
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func main() {
	port := strings.TrimSpace(os.Getenv("PORT"))
	if port == "" {
		port = "8080"
	}
	allowedOrigins := envList("ALLOWED_ORIGINS", "https://lagos-skies.pages.dev,http://localhost:8060,http://127.0.0.1:8060")
	maxRooms := envInt("MAX_ROOMS", 50)
	maxPlayers := envInt("MAX_PLAYERS", 200)
	budgetKBps := uint64(envInt("BANDWIDTH_BUDGET_KBPS", 1800))
	adminToken := strings.TrimSpace(os.Getenv("ADMIN_TOKEN"))

	var store d1.Store
	storeKind := "memory"
	if os.Getenv("D1_ACCOUNT_ID") != "" && os.Getenv("D1_DATABASE_ID") != "" && os.Getenv("D1_API_TOKEN") != "" {
		d1Client, err := d1.NewD1Store(os.Getenv("D1_ACCOUNT_ID"), os.Getenv("D1_DATABASE_ID"), os.Getenv("D1_API_TOKEN"))
		if err != nil {
			log.Fatalf("init D1 store: %v", err)
		}
		store = d1Client
		storeKind = "d1"
		log.Printf("[server] Cloudflare D1 store enabled")
	} else {
		store = d1.NewMemoryStore()
		log.Printf("[server] WARNING: D1 env vars unset; using ephemeral in-memory store")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	verifier, err := auth.NewGoogleVerifier(ctx, os.Getenv("GOOGLE_CLIENT_ID"))
	if err != nil {
		log.Fatalf("init Google verifier: %v", err)
	}
	authHandler := &auth.Handler{Store: store, Verifier: verifier}

	var blobs storage.BlobStore
	r2Endpoint := strings.TrimSpace(os.Getenv("R2_ENDPOINT"))
	if r2Endpoint == "" && strings.TrimSpace(os.Getenv("D1_ACCOUNT_ID")) != "" {
		r2Endpoint = "https://" + strings.TrimSpace(os.Getenv("D1_ACCOUNT_ID")) + ".r2.cloudflarestorage.com"
	}
	r2Bucket := strings.TrimSpace(os.Getenv("R2_BUCKET"))
	if r2Bucket == "" {
		r2Bucket = "lagos-skies-replays"
	}
	if r2Endpoint != "" && os.Getenv("R2_ACCESS_KEY_ID") != "" && os.Getenv("R2_SECRET_ACCESS_KEY") != "" {
		r2Store, rErr := storage.NewR2Store(r2Endpoint, r2Bucket, os.Getenv("R2_ACCESS_KEY_ID"), os.Getenv("R2_SECRET_ACCESS_KEY"))
		if rErr != nil {
			log.Fatalf("init R2 store: %v", rErr)
		}
		blobs = r2Store
		log.Printf("[server] Cloudflare R2 replay store enabled (bucket=%s)", r2Bucket)
	} else {
		localStore, lErr := storage.NewLocalStore(os.Getenv("REPLAY_LOCAL_DIR"))
		if lErr != nil {
			log.Printf("[server] WARNING: local replay store init failed: %v", lErr)
		} else {
			blobs = localStore
			log.Printf("[server] WARNING: R2 env vars unset; using local replay store fallback")
		}
	}

	arena := sim.NewLagosArena()
	tracker := metrics.NewTracker(budgetKBps)
	defer tracker.Stop()
	mm := matchmaker.NewManager(arena, store, tracker, maxRooms, maxPlayers)
	defer mm.StopAll()
	wsSrv := netws.NewServer(mm, authHandler, tracker, allowedOrigins)
	defer wsSrv.Close()
	wsSrv.ConfigureReplays(store, blobs, adminToken)

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		blobKind := "none"
		if blobs != nil {
			blobKind = blobs.Kind()
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "service": "lagos-skies-server", "store": storeKind, "replays": blobKind})
	})
	mux.HandleFunc("/api/v1/rooms", wsSrv.HandleRooms)
	mux.HandleFunc("/api/v1/replays", wsSrv.HandleReplays)
	mux.HandleFunc("/api/v1/replays/", wsSrv.HandleReplays)
	mux.HandleFunc("/ws/lobby", wsSrv.ServeLobbyWS)
	mux.HandleFunc("/ws/voice", wsSrv.ServeVoiceWS)
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if adminToken != "" && r.Header.Get("Authorization") != "Bearer "+adminToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(tracker.Stats())
	})
	mux.HandleFunc("/api/v1/auth/google", authHandler.GoogleSignIn)
	mux.HandleFunc("/api/v1/auth/me", authHandler.Me)
	mux.HandleFunc("/api/v1/auth/logout", authHandler.Logout)
	mux.HandleFunc("/api/v1/profile/username", authHandler.UpdateUsername)
	mux.HandleFunc("/api/v1/profile/check-username", authHandler.CheckUsername)
	mux.HandleFunc("/api/v1/profile/sync", authHandler.SyncProfile)
	mux.HandleFunc("/api/v1/armory/buy", authHandler.BuyWeapon)
	mux.HandleFunc("/api/v1/armory/equip", authHandler.EquipWeapon)
	mux.HandleFunc("/api/v1/armory/buy-jetpack", authHandler.BuyJetpack)
	mux.HandleFunc("/api/v1/armory/equip-jetpack", authHandler.EquipJetpack)
	mux.HandleFunc("/api/v1/wallet/reward", authHandler.ClaimReward)
	mux.HandleFunc("/api/v1/wallet/solo", authHandler.ClaimSoloCoins)
	mux.HandleFunc("/ws", wsSrv.ServeWS)

	srv := &http.Server{
		Addr:              "0.0.0.0:" + port,
		Handler:           withCORS(allowedOrigins, mux),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("[server] Lagos Skies Go server listening on :%s (max_rooms=%d, max_players=%d, budget=%d KB/s)", port, maxRooms, maxPlayers, budgetKBps)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	log.Printf("[server] draining gracefully...")
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutCancel()
	_ = srv.Shutdown(shutCtx)
}
