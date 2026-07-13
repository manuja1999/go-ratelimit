package ratelimit

import (
	"context"
	"errors"
	"time"
)

// ErrInvalidLimit is returned when a Limit is misconfigured.
var ErrInvalidLimit = errors.New("ratelimit: invalid limit (rate and period must be > 0)")

// Limit describes an allowance: Rate events per Period, with an optional Burst.
// Burst applies to the token-bucket and GCRA algorithms; when zero it defaults to
// Rate.
type Limit struct {
	Rate   int
	Period time.Duration
	Burst  int
}

// PerSecond builds a Limit of n events per second (burst = n).
func PerSecond(n int) Limit { return Limit{Rate: n, Period: time.Second, Burst: n} }

// PerMinute builds a Limit of n events per minute (burst = n).
func PerMinute(n int) Limit { return Limit{Rate: n, Period: time.Minute, Burst: n} }

// PerHour builds a Limit of n events per hour (burst = n).
func PerHour(n int) Limit { return Limit{Rate: n, Period: time.Hour, Burst: n} }

// WithBurst returns a copy of the limit with the given burst capacity.
func (l Limit) WithBurst(burst int) Limit { l.Burst = burst; return l }

func (l Limit) valid() bool { return l.Rate > 0 && l.Period > 0 }

func (l Limit) burstOrRate() int {
	if l.Burst > 0 {
		return l.Burst
	}
	return l.Rate
}

// ratePerSecond returns the refill rate in tokens/second.
func (l Limit) ratePerSecond() float64 {
	return float64(l.Rate) / l.Period.Seconds()
}

// Result is the outcome of a rate-limit check.
type Result struct {
	Allowed    bool          // whether the request may proceed
	Limit      int           // the ceiling (window size or burst)
	Remaining  int           // approximate remaining allowance in the current window
	RetryAfter time.Duration // how long to wait before retrying (0 when Allowed)
	ResetAfter time.Duration // until the limiter fully resets for this key
}

// Limiter decides whether requests identified by a key may proceed.
type Limiter interface {
	// Allow is AllowN with n = 1.
	Allow(ctx context.Context, key string) (Result, error)
	// AllowN attempts to consume n units of the allowance atomically.
	AllowN(ctx context.Context, key string, n int) (Result, error)
}

// algoFunc adapts a store method to the strategy used by a limiter.
type algoFunc func(ctx context.Context, key string, limit Limit, n int) (Result, error)

type limiter struct {
	limit Limit
	fn    algoFunc
}

func (l *limiter) Allow(ctx context.Context, key string) (Result, error) {
	return l.AllowN(ctx, key, 1)
}

func (l *limiter) AllowN(ctx context.Context, key string, n int) (Result, error) {
	if !l.limit.valid() {
		return Result{}, ErrInvalidLimit
	}
	if n <= 0 {
		n = 1
	}
	return l.fn(ctx, key, l.limit, n)
}

// NewFixedWindow returns a fixed-window limiter backed by the given store.
func NewFixedWindow(s FixedWindowStore, limit Limit) Limiter {
	return &limiter{limit: limit, fn: s.FixedWindow}
}

// NewSlidingWindow returns a sliding-window-log limiter backed by the given store.
func NewSlidingWindow(s SlidingWindowStore, limit Limit) Limiter {
	return &limiter{limit: limit, fn: s.SlidingWindow}
}

// NewTokenBucket returns a token-bucket limiter backed by the given store.
func NewTokenBucket(s TokenBucketStore, limit Limit) Limiter {
	return &limiter{limit: limit, fn: s.TokenBucket}
}

// NewGCRA returns a GCRA limiter backed by the given store.
func NewGCRA(s GCRAStore, limit Limit) Limiter {
	return &limiter{limit: limit, fn: s.GCRA}
}
