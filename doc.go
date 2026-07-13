// Package ratelimit provides distributed rate limiting with pluggable algorithms
// and storage backends.
//
// Four algorithms are available behind a single Limiter interface:
//
//   - Fixed window   – simplest; a counter per aligned time window.
//   - Sliding window – accurate; a log of request timestamps.
//   - Token bucket   – smooth with configurable burst.
//   - GCRA           – "leaky bucket as a meter"; smoothest shaping.
//
// Each is backed by a Store. MemoryStore is process-local (good for single
// instances, tests and benchmarks); RedisStore is distributed and correct across
// many instances because every decision is a single atomic Lua script.
//
//	store := ratelimit.NewRedisStore(rdb)
//	limiter := ratelimit.NewTokenBucket(store, ratelimit.PerMinute(100))
//	res, err := limiter.Allow(ctx, userID)
//	if err == nil && !res.Allowed {
//		// reject with 429, res.RetryAfter tells the client when to retry
//	}
package ratelimit
