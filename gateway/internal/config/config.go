package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	Addr            string
	RedisAddr       string
	RedisPassword   string
	RedisDB         int
	DatabaseURL     string
	PaymentsURL     string
	InternalToken   string
	LogLevel        string
	ShutdownTimeout time.Duration
	UpstreamTimeout time.Duration
	CacheTTL        time.Duration
	PolicyChannel   string
	IdempotencyTTL  time.Duration
}

func Load() (Config, error) {
	cfg := Config{
		Addr:            getenv("GATEWAY_ADDR", ":8080"),
		RedisAddr:       getenv("REDIS_ADDR", "localhost:6379"),
		RedisPassword:   os.Getenv("REDIS_PASSWORD"),
		DatabaseURL:     getenv("DATABASE_URL", "postgres://payments:payments@localhost:5432/payments"),
		PaymentsURL:     getenv("PAYMENTS_URL", "http://localhost:8081"),
		InternalToken:   os.Getenv("PAYMENTS_INTERNAL_TOKEN"),
		LogLevel:        getenv("LOG_LEVEL", "info"),
		ShutdownTimeout: durationEnv("SHUTDOWN_TIMEOUT", 15*time.Second),
		UpstreamTimeout: durationEnv("UPSTREAM_TIMEOUT", 10*time.Second),
		CacheTTL:        durationEnv("POLICY_CACHE_TTL", 30*time.Second),
		PolicyChannel:   getenv("POLICY_CHANNEL", "pay:policy-updates"),
		IdempotencyTTL:  durationEnv("IDEMPOTENCY_TTL", 24*time.Hour),
	}
	if cfg.InternalToken == "" {
		return Config{}, fmt.Errorf("PAYMENTS_INTERNAL_TOKEN is required")
	}
	db, err := strconv.Atoi(getenv("REDIS_DB", "0"))
	if err != nil {
		return Config{}, fmt.Errorf("REDIS_DB: %w", err)
	}
	cfg.RedisDB = db
	return cfg, nil
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func durationEnv(key string, fallback time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return d
}
