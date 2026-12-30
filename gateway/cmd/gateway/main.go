package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/avi30ch/payements-llm-gateway/gateway/internal/config"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/fraud"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/idempotency"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/metrics"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/policy"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/proxy"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/ratelimit"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/server"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/spend"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("invalid config", "err", err)
		os.Exit(1)
	}

	log := newLogger(cfg.LogLevel)
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	defer func() { _ = rdb.Close() }()

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		cancel()
		log.Error("redis ping failed", "err", err, "addr", cfg.RedisAddr)
		os.Exit(1)
	}
	cancel()

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Error("postgres connect failed", "err", err)
		os.Exit(1)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		log.Error("postgres ping failed", "err", err)
		os.Exit(1)
	}
	if err := migrate(ctx, pool); err != nil {
		log.Error("migrate failed", "err", err)
		os.Exit(1)
	}

	store := policy.NewStore(rdb, cfg.CacheTTL)
	go policy.WatchUpdates(ctx, rdb, cfg.PolicyChannel, store, log)

	idemp := idempotency.New(pool, rdb, cfg.IdempotencyTTL)
	go func() {
		ticker := time.NewTicker(10 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = idemp.PurgeExpired(context.Background())
			}
		}
	}()

	srv := server.New(
		log,
		store,
		ratelimit.New(rdb),
		spend.New(rdb),
		idemp,
		fraud.New(rdb),
		proxy.New(cfg.UpstreamTimeout, cfg.InternalToken),
		metrics.New(),
		rdb,
		pool,
		cfg.PaymentsURL,
	)
	httpServer := &http.Server{
		Addr:              cfg.Addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		log.Info("payments gateway listening", "addr", cfg.Addr)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server failed", "err", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	log.Info("shutting down")
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer shutdownCancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Error("graceful shutdown failed", "err", err)
		os.Exit(1)
	}
}

func migrate(ctx context.Context, pool *pgxpool.Pool) error {
	candidates := []string{"migrations/001_init.sql", "gateway/migrations/001_init.sql", "/app/migrations/001_init.sql"}
	if exe, err := os.Executable(); err == nil {
		candidates = append(candidates, filepath.Join(filepath.Dir(exe), "migrations", "001_init.sql"))
	}
	var sqlBytes []byte
	var err error
	for _, path := range candidates {
		sqlBytes, err = os.ReadFile(path)
		if err == nil {
			break
		}
	}
	if len(sqlBytes) == 0 {
		return errors.New("could not find gateway migrations")
	}
	_, err = pool.Exec(ctx, string(sqlBytes))
	return err
}

func newLogger(level string) *slog.Logger {
	var lv slog.Level
	switch level {
	case "debug":
		lv = slog.LevelDebug
	case "warn":
		lv = slog.LevelWarn
	case "error":
		lv = slog.LevelError
	default:
		lv = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lv}))
}
