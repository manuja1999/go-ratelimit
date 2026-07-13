package ratelimit_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ratelimit "github.com/manuja1999/go-ratelimit"
)

// clock is a deterministic, concurrency-safe time source for tests.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock { return &clock{t: time.Unix(1_000_000, 0)} }

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

var algoNames = []string{"fixed_window", "sliding_window", "token_bucket", "gcra"}

// buildLimiter returns one limiter per algorithm over the same store/limit so a
// shared behaviour ("first `rate` allowed, then denied") can be asserted uniformly.
func buildLimiter(name string, store ratelimit.Store, limit ratelimit.Limit) ratelimit.Limiter {
	switch name {
	case "fixed_window":
		return ratelimit.NewFixedWindow(store, limit)
	case "sliding_window":
		return ratelimit.NewSlidingWindow(store, limit)
	case "token_bucket":
		return ratelimit.NewTokenBucket(store, limit)
	case "gcra":
		return ratelimit.NewGCRA(store, limit)
	default:
		return nil
	}
}

func TestAllowsUpToLimitThenDenies(t *testing.T) {
	ctx := context.Background()
	const rate = 3

	for _, name := range algoNames {
		t.Run(name, func(t *testing.T) {
			clk := newClock()
			store := ratelimit.NewMemoryStore(ratelimit.WithClock(clk.Now))
			limit := ratelimit.Limit{Rate: rate, Period: time.Second, Burst: rate}
			lim := buildLimiter(name, store, limit)

			for i := 0; i < rate; i++ {
				res, err := lim.Allow(ctx, "k")
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if !res.Allowed {
					t.Fatalf("request %d should be allowed", i+1)
				}
			}

			res, err := lim.Allow(ctx, "k")
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if res.Allowed {
				t.Fatalf("request %d should be denied", rate+1)
			}
			if res.RetryAfter <= 0 {
				t.Fatalf("denied result should report RetryAfter > 0, got %v", res.RetryAfter)
			}
		})
	}
}

func TestFixedWindow_ResetsNextWindow(t *testing.T) {
	clk := newClock()
	store := ratelimit.NewMemoryStore(ratelimit.WithClock(clk.Now))
	lim := ratelimit.NewFixedWindow(store, ratelimit.Limit{Rate: 2, Period: time.Second})

	mustAllow(t, lim, "k", true)
	mustAllow(t, lim, "k", true)
	mustAllow(t, lim, "k", false)

	clk.Advance(time.Second)
	mustAllow(t, lim, "k", true) // new window
}

func TestSlidingWindow_DeniesUntilOldestLeaves(t *testing.T) {
	clk := newClock()
	store := ratelimit.NewMemoryStore(ratelimit.WithClock(clk.Now))
	lim := ratelimit.NewSlidingWindow(store, ratelimit.Limit{Rate: 3, Period: time.Second})

	for i := 0; i < 3; i++ {
		mustAllow(t, lim, "k", true)
	}
	mustAllow(t, lim, "k", false)

	clk.Advance(500 * time.Millisecond)
	mustAllow(t, lim, "k", false) // first 3 still inside the 1s window

	clk.Advance(600 * time.Millisecond) // now >1s since the first requests
	mustAllow(t, lim, "k", true)
}

func TestTokenBucket_RefillsOverTime(t *testing.T) {
	clk := newClock()
	store := ratelimit.NewMemoryStore(ratelimit.WithClock(clk.Now))
	// 10 tokens/sec, burst 3.
	lim := ratelimit.NewTokenBucket(store, ratelimit.Limit{Rate: 10, Period: time.Second, Burst: 3})

	for i := 0; i < 3; i++ {
		mustAllow(t, lim, "k", true)
	}
	mustAllow(t, lim, "k", false)

	clk.Advance(100 * time.Millisecond) // refill exactly 1 token
	mustAllow(t, lim, "k", true)
	mustAllow(t, lim, "k", false)
}

func TestGCRA_ShapesRate(t *testing.T) {
	clk := newClock()
	store := ratelimit.NewMemoryStore(ratelimit.WithClock(clk.Now))
	lim := ratelimit.NewGCRA(store, ratelimit.Limit{Rate: 10, Period: time.Second, Burst: 3})

	for i := 0; i < 3; i++ {
		mustAllow(t, lim, "k", true) // burst
	}
	mustAllow(t, lim, "k", false)

	clk.Advance(100 * time.Millisecond) // one emission interval
	mustAllow(t, lim, "k", true)
}

func TestInvalidLimit(t *testing.T) {
	store := ratelimit.NewMemoryStore()
	lim := ratelimit.NewFixedWindow(store, ratelimit.Limit{})
	_, err := lim.Allow(context.Background(), "k")
	if !errors.Is(err, ratelimit.ErrInvalidLimit) {
		t.Fatalf("expected ErrInvalidLimit, got %v", err)
	}
}

// TestConcurrency_ExactlyLimitAllowed proves the store is race-free: with a huge
// period (negligible refill) exactly `burst`/`rate` requests are admitted no matter
// how many goroutines race for the same key.
func TestConcurrency_ExactlyLimitAllowed(t *testing.T) {
	ctx := context.Background()
	const workers = 500

	cases := map[string]ratelimit.Limiter{}
	store := ratelimit.NewMemoryStore()
	cases["token_bucket"] = ratelimit.NewTokenBucket(store, ratelimit.Limit{Rate: 1, Period: time.Hour, Burst: 100})
	cases["fixed_window"] = ratelimit.NewFixedWindow(ratelimit.NewMemoryStore(), ratelimit.Limit{Rate: 100, Period: time.Hour})

	for name, lim := range cases {
		t.Run(name, func(t *testing.T) {
			var allowed int64
			var wg sync.WaitGroup
			wg.Add(workers)
			for i := 0; i < workers; i++ {
				go func() {
					defer wg.Done()
					res, err := lim.Allow(ctx, "hot-key")
					if err == nil && res.Allowed {
						atomic.AddInt64(&allowed, 1)
					}
				}()
			}
			wg.Wait()
			if allowed != 100 {
				t.Fatalf("expected exactly 100 allowed, got %d", allowed)
			}
		})
	}
}

func mustAllow(t *testing.T, lim ratelimit.Limiter, key string, want bool) {
	t.Helper()
	res, err := lim.Allow(context.Background(), key)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Allowed != want {
		t.Fatalf("Allowed = %v, want %v (remaining=%d retry=%v)", res.Allowed, want, res.Remaining, res.RetryAfter)
	}
}
