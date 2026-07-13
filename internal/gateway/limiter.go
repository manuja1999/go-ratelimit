package gateway

import (
	"context"
	"io"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/redis/go-redis/v9"

	ratelimit "github.com/manuja1999/go-ratelimit"
	"github.com/manuja1999/go-ratelimit/middleware"
)

type noopCloser struct{}

func (noopCloser) Close() error { return nil }

// Build constructs the limiter, key function and a closer for the chosen backend.
func Build(cfg Config) (ratelimit.Limiter, middleware.FiberKeyFunc, io.Closer, error) {
	limit := ratelimit.Limit{Rate: cfg.Rate, Period: cfg.Period, Burst: cfg.Burst}

	var (
		store  ratelimit.Store
		closer io.Closer = noopCloser{}
	)
	if cfg.RedisAddr != "" {
		client := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := client.Ping(ctx).Err(); err != nil {
			return nil, nil, nil, err
		}
		store = ratelimit.NewRedisStore(client)
		closer = client
	} else {
		store = ratelimit.NewMemoryStore()
	}

	var lim ratelimit.Limiter
	switch cfg.Algorithm {
	case "fixed_window":
		lim = ratelimit.NewFixedWindow(store, limit)
	case "sliding_window":
		lim = ratelimit.NewSlidingWindow(store, limit)
	case "gcra":
		lim = ratelimit.NewGCRA(store, limit)
	default:
		lim = ratelimit.NewTokenBucket(store, limit)
	}

	keyFn := func(c *fiber.Ctx) string {
		if cfg.KeyBy == "header" {
			if v := c.Get(cfg.KeyHeader); v != "" {
				return "key:" + v
			}
		}
		return "ip:" + c.IP()
	}

	return lim, keyFn, closer, nil
}
