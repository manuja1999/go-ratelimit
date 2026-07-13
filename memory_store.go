package ratelimit

import (
	"context"
	"math"
	"sync"
	"time"
)

// MemoryStore is a process-local Store. It is safe for concurrent use and ideal
// for single-instance deployments, tests and benchmarks. For multiple instances
// use RedisStore, which keeps a single shared, atomic view.
//
// Expired state is reclaimed lazily on access; call Purge periodically if a large
// number of distinct keys is short-lived.
type MemoryStore struct {
	mu   sync.Mutex
	now  func() time.Time
	tb   map[string]*tbState
	gcra map[string]float64 // theoretical arrival time, unix seconds
	fw   map[string]*fwState
	sw   map[string][]int64 // request timestamps, unix nanos (sorted ascending)
}

type tbState struct {
	tokens float64
	lastNs int64
}

type fwState struct {
	windowStartNs int64
	count         int
}

// MemoryOption configures a MemoryStore.
type MemoryOption func(*MemoryStore)

// WithClock overrides the time source (used to make tests deterministic).
func WithClock(fn func() time.Time) MemoryOption {
	return func(m *MemoryStore) { m.now = fn }
}

// NewMemoryStore builds an in-memory store.
func NewMemoryStore(opts ...MemoryOption) *MemoryStore {
	m := &MemoryStore{
		now:  time.Now,
		tb:   make(map[string]*tbState),
		gcra: make(map[string]float64),
		fw:   make(map[string]*fwState),
		sw:   make(map[string][]int64),
	}
	for _, o := range opts {
		o(m)
	}
	return m
}

// FixedWindow implements FixedWindowStore.
func (m *MemoryStore) FixedWindow(_ context.Context, key string, limit Limit, n int) (Result, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	start := now.Truncate(limit.Period)
	resetAfter := start.Add(limit.Period).Sub(now)

	st := m.fw[key]
	if st == nil || st.windowStartNs != start.UnixNano() {
		st = &fwState{windowStartNs: start.UnixNano()}
		m.fw[key] = st
	}

	if st.count+n > limit.Rate {
		return Result{
			Allowed: false, Limit: limit.Rate,
			Remaining:  max(0, limit.Rate-st.count),
			RetryAfter: resetAfter, ResetAfter: resetAfter,
		}, nil
	}
	st.count += n
	return Result{
		Allowed: true, Limit: limit.Rate,
		Remaining:  limit.Rate - st.count,
		ResetAfter: resetAfter,
	}, nil
}

// SlidingWindow implements SlidingWindowStore.
func (m *MemoryStore) SlidingWindow(_ context.Context, key string, limit Limit, n int) (Result, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	cutoff := now.Add(-limit.Period).UnixNano()

	ts := m.sw[key]
	idx := 0
	for idx < len(ts) && ts[idx] <= cutoff {
		idx++
	}
	ts = ts[idx:]

	if len(ts)+n > limit.Rate {
		retry := limit.Period
		if len(ts) > 0 {
			retry = time.Unix(0, ts[0]).Add(limit.Period).Sub(now)
		}
		m.sw[key] = ts
		return Result{
			Allowed: false, Limit: limit.Rate,
			Remaining:  max(0, limit.Rate-len(ts)),
			RetryAfter: retry, ResetAfter: limit.Period,
		}, nil
	}

	nowNs := now.UnixNano()
	for i := 0; i < n; i++ {
		ts = append(ts, nowNs)
	}
	m.sw[key] = ts
	return Result{
		Allowed: true, Limit: limit.Rate,
		Remaining:  limit.Rate - len(ts),
		ResetAfter: limit.Period,
	}, nil
}

// TokenBucket implements TokenBucketStore.
func (m *MemoryStore) TokenBucket(_ context.Context, key string, limit Limit, n int) (Result, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	burst := float64(limit.burstOrRate())
	rate := limit.ratePerSecond()

	st := m.tb[key]
	if st == nil {
		st = &tbState{tokens: burst, lastNs: now.UnixNano()}
		m.tb[key] = st
	}

	elapsed := float64(now.UnixNano()-st.lastNs) / 1e9
	if elapsed > 0 {
		st.tokens = math.Min(burst, st.tokens+elapsed*rate)
		st.lastNs = now.UnixNano()
	}

	if st.tokens >= float64(n) {
		st.tokens -= float64(n)
		resetAfter := secondsToDuration((burst - st.tokens) / rate)
		return Result{
			Allowed: true, Limit: int(burst),
			Remaining: int(st.tokens), ResetAfter: resetAfter,
		}, nil
	}
	retry := secondsToDuration((float64(n) - st.tokens) / rate)
	return Result{
		Allowed: false, Limit: int(burst),
		Remaining: int(st.tokens), RetryAfter: retry, ResetAfter: retry,
	}, nil
}

// GCRA implements GCRAStore.
func (m *MemoryStore) GCRA(_ context.Context, key string, limit Limit, n int) (Result, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := float64(m.now().UnixNano()) / 1e9
	emission := limit.Period.Seconds() / float64(limit.Rate)
	burst := limit.burstOrRate()
	increment := emission * float64(n)
	burstOffset := emission * float64(burst)

	tat, ok := m.gcra[key]
	if !ok || tat < now {
		tat = now
	}
	newTat := tat + increment
	allowAt := newTat - burstOffset
	diff := now - allowAt

	// gcraEpsilon absorbs float rounding so an exact-boundary request (diff == 0)
	// is admitted deterministically.
	if diff < -gcraEpsilon {
		return Result{
			Allowed: false, Limit: burst, Remaining: 0,
			RetryAfter: secondsToDuration(-diff),
			ResetAfter: secondsToDuration(tat - now),
		}, nil
	}
	m.gcra[key] = newTat
	return Result{
		Allowed: true, Limit: burst,
		Remaining:  int(diff / emission),
		ResetAfter: secondsToDuration(newTat - now),
	}, nil
}

// Purge removes state that has fully expired as of now, bounding memory use.
func (m *MemoryStore) Purge() {
	m.mu.Lock()
	defer m.mu.Unlock()
	nowNs := m.now().UnixNano()

	for k, st := range m.fw {
		if nowNs-st.windowStartNs > int64(2*time.Hour) {
			delete(m.fw, k)
		}
	}
	for k, ts := range m.sw {
		if len(ts) == 0 || nowNs-ts[len(ts)-1] > int64(time.Hour) {
			delete(m.sw, k)
		}
	}
}

// gcraEpsilon is a sub-nanosecond tolerance (in seconds) that keeps boundary
// decisions stable against floating-point rounding.
const gcraEpsilon = 1e-9

func secondsToDuration(s float64) time.Duration {
	if s < 0 {
		return 0
	}
	return time.Duration(s * float64(time.Second))
}
