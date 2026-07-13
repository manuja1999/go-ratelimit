package ratelimit

import "context"

// The store interfaces are intentionally small (Interface Segregation): a limiter
// depends only on the single method it needs. Both MemoryStore and RedisStore
// implement all of them, so any algorithm can run on any backend.

// FixedWindowStore backs the fixed-window algorithm.
type FixedWindowStore interface {
	FixedWindow(ctx context.Context, key string, limit Limit, n int) (Result, error)
}

// SlidingWindowStore backs the sliding-window-log algorithm.
type SlidingWindowStore interface {
	SlidingWindow(ctx context.Context, key string, limit Limit, n int) (Result, error)
}

// TokenBucketStore backs the token-bucket algorithm.
type TokenBucketStore interface {
	TokenBucket(ctx context.Context, key string, limit Limit, n int) (Result, error)
}

// GCRAStore backs the GCRA algorithm.
type GCRAStore interface {
	GCRA(ctx context.Context, key string, limit Limit, n int) (Result, error)
}

// Store is the union of all backend capabilities.
type Store interface {
	FixedWindowStore
	SlidingWindowStore
	TokenBucketStore
	GCRAStore
}
