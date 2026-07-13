//go:build integration

// Integration tests for the Redis-backed store. Run with:
//
//	go test -tags=integration ./...
//
// Requires a reachable Redis; set REDIS_ADDR (default localhost:6379).
package ratelimit_test

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	ratelimit "github.com/manuja1999/go-ratelimit"
)

func newRedisStore(t *testing.T) *ratelimit.RedisStore {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	if err := client.Ping(context.Background()).Err(); err != nil {
		t.Skipf("redis not reachable at %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = client.Close() })
	// unique prefix per test to avoid cross-test interference
	return ratelimit.NewRedisStore(client, ratelimit.WithKeyPrefix("rltest:"+t.Name()+":"))
}

func TestRedis_AllAlgorithms_LimitEnforced(t *testing.T) {
	ctx := context.Background()
	store := newRedisStore(t)
	const rate = 5

	build := map[string]ratelimit.Limiter{
		"fixed_window":   ratelimit.NewFixedWindow(store, ratelimit.Limit{Rate: rate, Period: 2 * time.Second}),
		"sliding_window": ratelimit.NewSlidingWindow(store, ratelimit.Limit{Rate: rate, Period: 2 * time.Second}),
		"token_bucket":   ratelimit.NewTokenBucket(store, ratelimit.Limit{Rate: 1, Period: time.Hour, Burst: rate}),
		"gcra":           ratelimit.NewGCRA(store, ratelimit.Limit{Rate: 1, Period: time.Hour, Burst: rate}),
	}

	for name, lim := range build {
		t.Run(name, func(t *testing.T) {
			key := "k"
			allowed := 0
			for i := 0; i < rate*2; i++ {
				res, err := lim.Allow(ctx, key)
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if res.Allowed {
					allowed++
				}
			}
			if allowed != rate {
				t.Fatalf("expected %d allowed, got %d", rate, allowed)
			}
		})
	}
}

// TestRedis_DistributedCorrectness simulates many app instances (goroutines) hitting
// one shared key and asserts the global cap holds exactly.
func TestRedis_DistributedCorrectness(t *testing.T) {
	ctx := context.Background()
	store := newRedisStore(t)
	lim := ratelimit.NewTokenBucket(store, ratelimit.Limit{Rate: 1, Period: time.Hour, Burst: 50})

	var allowed int64
	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if res, err := lim.Allow(ctx, "shared"); err == nil && res.Allowed {
				atomic.AddInt64(&allowed, 1)
			}
		}()
	}
	wg.Wait()

	if allowed != 50 {
		t.Fatalf("expected exactly 50 allowed across instances, got %d", allowed)
	}
}
