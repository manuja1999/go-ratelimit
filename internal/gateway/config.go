// Package gateway wires the ratelimit library into a small reverse-proxy service.
package gateway

import (
	"errors"
	"os"
	"strconv"
	"time"
)

// Config is the gateway's runtime configuration, sourced from environment variables.
type Config struct {
	Port            int
	UpstreamURL     string
	RedisAddr       string // empty → in-memory store
	Algorithm       string // token_bucket | sliding_window | fixed_window | gcra
	Rate            int
	Period          time.Duration
	Burst           int
	KeyBy           string // ip | header
	KeyHeader       string
	FailOpen        bool
	ShutdownTimeout time.Duration
}

// Load reads configuration from the environment, applying defaults.
func Load() (Config, error) {
	cfg := Config{
		Port:            envInt("PORT", 8080),
		UpstreamURL:     os.Getenv("UPSTREAM_URL"),
		RedisAddr:       os.Getenv("REDIS_ADDR"),
		Algorithm:       envStr("ALGORITHM", "token_bucket"),
		Rate:            envInt("RATE", 100),
		Period:          envDur("PERIOD", time.Minute),
		Burst:           envInt("BURST", 0),
		KeyBy:           envStr("KEY_BY", "ip"),
		KeyHeader:       envStr("KEY_HEADER", "X-API-Key"),
		FailOpen:        envBool("FAIL_OPEN", false),
		ShutdownTimeout: envDur("SHUTDOWN_TIMEOUT", 15*time.Second),
	}
	if cfg.UpstreamURL == "" {
		return cfg, errors.New("gateway: UPSTREAM_URL is required")
	}
	return cfg, nil
}

func envStr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envBool(key string, def bool) bool {
	if v := os.Getenv(key); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return def
}

func envDur(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}
