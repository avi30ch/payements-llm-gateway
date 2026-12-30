package config

import (
	"fmt"
	"os"
	"time"
)

type Config struct {
	Addr            string
	DatabaseURL     string
	InternalToken   string
	LogLevel        string
	ShutdownTimeout time.Duration
	WebhookTimeout  time.Duration
}

func Load() (Config, error) {
	cfg := Config{
		Addr:            getenv("PAYMENTS_ADDR", ":8081"),
		DatabaseURL:     getenv("DATABASE_URL", "postgres://payments:payments@localhost:5432/payments"),
		InternalToken:   os.Getenv("PAYMENTS_INTERNAL_TOKEN"),
		LogLevel:        getenv("LOG_LEVEL", "info"),
		ShutdownTimeout: durationEnv("SHUTDOWN_TIMEOUT", 15*time.Second),
		WebhookTimeout:  durationEnv("WEBHOOK_TIMEOUT", 5*time.Second),
	}
	if cfg.InternalToken == "" {
		return Config{}, fmt.Errorf("PAYMENTS_INTERNAL_TOKEN is required")
	}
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
