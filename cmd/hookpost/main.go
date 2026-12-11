// Command hookpost runs the HTTP API, the delivery dispatcher and housekeeping in one process.
// Several replicas can run against the same database; the dispatcher coordinates through row locks.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Shashwat-tank/hookpost/internal/api"
	"github.com/Shashwat-tank/hookpost/internal/delivery"
	"github.com/Shashwat-tank/hookpost/internal/ratelimit"
	"github.com/Shashwat-tank/hookpost/internal/store"
)

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envFloat(key string, def float64) float64 {
	if f, err := strconv.ParseFloat(os.Getenv(key), 64); err == nil && f > 0 {
		return f
	}
	return def
}

func envInt(key string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(key)); err == nil && n >= 0 {
		return n
	}
	return def
}

func envDur(key string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(os.Getenv(key)); err == nil && d > 0 {
		return d
	}
	return def
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		return errors.New("DATABASE_URL is required")
	}
	pool, err := store.Open(ctx, dbURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	st := delivery.NewStore(pool)

	var keys []string
	for _, k := range strings.Split(os.Getenv("API_KEYS"), ",") {
		if k = strings.TrimSpace(k); k != "" {
			keys = append(keys, k)
		}
	}

	demoMode := env("DEMO_MODE", "false") == "true"
	disp := delivery.NewDispatcher(pool, env("ALLOW_PRIVATE_WEBHOOKS", "false") == "true", log)
	if demoMode { // short timings so visitors can watch retries and the circuit breaker happen
		disp.BaseBackoff, disp.MaxBackoff, disp.MaxAttempts, disp.DisableAfter = 3*time.Second, time.Minute, 6, 8
	}
	disp.BaseBackoff = envDur("RETRY_BASE", disp.BaseBackoff)
	disp.MaxBackoff = envDur("RETRY_MAX", disp.MaxBackoff)
	disp.MaxAttempts = envInt("MAX_ATTEMPTS", disp.MaxAttempts)
	disp.DisableAfter = envInt("DISABLE_AFTER", disp.DisableAfter)

	var demo *api.Demo
	if demoMode {
		demoKey := env("DEMO_API_KEY", "sk_test_demo")
		keys = append(keys, demoKey)
		port := env("PORT", "8080")
		publicURL := strings.TrimRight(env("PUBLIC_URL", env("RENDER_EXTERNAL_URL", "http://localhost:"+port)), "/")
		if demo, err = api.SetupDemo(ctx, pool, st, demoKey, publicURL); err != nil {
			return err
		}
		log.Info("demo mode on", "public_url", publicURL)
	}
	if len(keys) == 0 {
		return errors.New("set API_KEYS (comma separated) or DEMO_MODE=true")
	}

	srv := api.New(api.Config{
		Pool:    pool,
		Store:   st,
		APIKeys: keys,
		Limiter: ratelimit.New(envFloat("RATE_LIMIT_RPS", 10), envFloat("RATE_LIMIT_BURST", 40)),
		Log:     log,
		Demo:    demo,
	})

	go disp.Run(ctx)
	go housekeeping(ctx, pool, log)

	httpSrv := &http.Server{
		Addr:              ":" + env("PORT", "8080"),
		Handler:           srv,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	errc := make(chan error, 1)
	go func() {
		log.Info("listening", "addr", httpSrv.Addr)
		errc <- httpSrv.ListenAndServe()
	}()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return httpSrv.Shutdown(shutdownCtx)
}

// housekeeping expires idempotency keys after a day and old delivery history after a week.
func housekeeping(ctx context.Context, pool *pgxpool.Pool, log *slog.Logger) {
	t := time.NewTicker(10 * time.Minute)
	defer t.Stop()
	retention := envDur("RETENTION", 7*24*time.Hour)
	for {
		if n, err := api.PruneIdempotencyKeys(ctx, pool, 24*time.Hour); err != nil && ctx.Err() == nil {
			log.Error("prune idempotency keys", "err", err)
		} else if n > 0 {
			log.Info("pruned idempotency keys", "count", n)
		}
		if n, err := store.PruneHistory(ctx, pool, retention); err != nil && ctx.Err() == nil {
			log.Error("prune history", "err", err)
		} else if n > 0 {
			log.Info("pruned old events", "count", n)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
