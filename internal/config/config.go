// Package config holds application configuration and all shared constants.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// ── Constants ─────────────────────────────────────────────────────────────────

const (
	DefaultPort             = "8080"
	DefaultLogLevel         = "info"
	DefaultMaxBatchSize     = 1000
	DefaultMaxBatchBytes    = 5 * 1024 * 1024 // 5 MB
	DefaultDedupWindowHours = 24

	APIKeyPrefixPublishable = "mbp_pub_"
	APIKeyPrefixSecret      = "mbp_sec_"

	ConsistencyEventual = "eventual"
	ConsistencyExact    = "exact"

	QueuePollInterval  = 500 * time.Millisecond
	QueueBatchSize     = 100
	QueueClaimDuration = 5 * time.Minute
)

// ── Config ────────────────────────────────────────────────────────────────────

// Config holds all application configuration derived from environment variables.
type Config struct {
	DatabaseURL      string
	APIMasterKey     string
	Port             string
	LogLevel         string
	EncryptionKey    string
	MaxBatchSize     int
	DedupWindowHours int
	CORSOrigins      string // comma-separated allowed origins; "*" allows all
}

// LoadConfig reads required environment variables and fails fast on missing ones.
func LoadConfig() (*Config, error) {
	cfg := &Config{
		DatabaseURL:      os.Getenv("DATABASE_URL"),
		APIMasterKey:     os.Getenv("API_MASTER_KEY"),
		Port:             EnvOrDefault("PORT", DefaultPort),
		LogLevel:         EnvOrDefault("LOG_LEVEL", DefaultLogLevel),
		EncryptionKey:    os.Getenv("ENCRYPTION_KEY"),
		MaxBatchSize:     EnvIntOrDefault("MAX_BATCH_SIZE", DefaultMaxBatchSize),
		DedupWindowHours: EnvIntOrDefault("DEDUP_WINDOW_HOURS", DefaultDedupWindowHours),
		CORSOrigins:      EnvOrDefault("CORS_ORIGINS", "http://localhost:3000"),
	}

	var missing []string
	if cfg.DatabaseURL == "" {
		missing = append(missing, "DATABASE_URL")
	}
	if cfg.APIMasterKey == "" {
		missing = append(missing, "API_MASTER_KEY")
	}
	if cfg.EncryptionKey == "" {
		missing = append(missing, "ENCRYPTION_KEY")
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("missing required environment variables: %s", strings.Join(missing, ", "))
	}
	return cfg, nil
}

func EnvOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func EnvIntOrDefault(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}
