package ratelimit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisStore is a distributed Store. Every decision runs as a single atomic Lua
// script on the server, so many application instances share one correct view and
// there are no read-modify-write races. It accepts a redis.UniversalClient, so it
// works against a standalone server or a Redis Cluster.
type RedisStore struct {
	client redis.UniversalClient
	prefix string
}

// RedisOption configures a RedisStore.
type RedisOption func(*RedisStore)

// WithKeyPrefix namespaces all keys written by the store (default "rl:").
func WithKeyPrefix(prefix string) RedisOption {
	return func(s *RedisStore) { s.prefix = prefix }
}

// NewRedisStore builds a Redis-backed store.
func NewRedisStore(client redis.UniversalClient, opts ...RedisOption) *RedisStore {
	s := &RedisStore{client: client, prefix: "rl:"}
	for _, o := range opts {
		o(s)
	}
	return s
}

func (s *RedisStore) key(k string) string { return s.prefix + k }

// FixedWindow implements FixedWindowStore.
func (s *RedisStore) FixedWindow(ctx context.Context, key string, limit Limit, n int) (Result, error) {
	return s.run(ctx, fixedWindowScript, key,
		limit.Rate, limit.Period.Milliseconds(), n)
}

// SlidingWindow implements SlidingWindowStore.
func (s *RedisStore) SlidingWindow(ctx context.Context, key string, limit Limit, n int) (Result, error) {
	token, err := randToken()
	if err != nil {
		return Result{}, err
	}
	return s.run(ctx, slidingWindowScript, key,
		limit.Rate, limit.Period.Milliseconds(), n, token)
}

// TokenBucket implements TokenBucketStore.
func (s *RedisStore) TokenBucket(ctx context.Context, key string, limit Limit, n int) (Result, error) {
	return s.run(ctx, tokenBucketScript, key,
		limit.ratePerSecond(), limit.burstOrRate(), n)
}

// GCRA implements GCRAStore.
func (s *RedisStore) GCRA(ctx context.Context, key string, limit Limit, n int) (Result, error) {
	return s.run(ctx, gcraScript, key,
		limit.Rate, limit.Period.Seconds(), limit.burstOrRate(), n)
}

func (s *RedisStore) run(ctx context.Context, script *redis.Script, key string, args ...any) (Result, error) {
	raw, err := script.Run(ctx, s.client, []string{s.key(key)}, args...).Result()
	if err != nil {
		return Result{}, err
	}
	return parseResult(raw)
}

// parseResult decodes the {allowed, limit, remaining, retry_ms, reset_ms} array
// returned by every script.
func parseResult(v any) (Result, error) {
	arr, ok := v.([]any)
	if !ok || len(arr) < 5 {
		return Result{}, fmt.Errorf("ratelimit: unexpected script result %v", v)
	}
	toInt := func(x any) int64 {
		n, _ := x.(int64)
		return n
	}
	return Result{
		Allowed:    toInt(arr[0]) == 1,
		Limit:      int(toInt(arr[1])),
		Remaining:  int(toInt(arr[2])),
		RetryAfter: time.Duration(toInt(arr[3])) * time.Millisecond,
		ResetAfter: time.Duration(toInt(arr[4])) * time.Millisecond,
	}, nil
}

func randToken() (string, error) {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// All scripts return: {allowed(0|1), limit, remaining, retry_after_ms, reset_after_ms}
// and use redis.call('TIME') so the server clock is authoritative for every caller.

var fixedWindowScript = redis.NewScript(`
local limit  = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local n      = tonumber(ARGV[3])
local t   = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local window_start = now - (now % window)
local reset_after  = window_start + window - now

local stored_start = tonumber(redis.call('HGET', KEYS[1], 's') or '-1')
local count = tonumber(redis.call('HGET', KEYS[1], 'c') or '0')
if stored_start ~= window_start then
  count = 0
  redis.call('HSET', KEYS[1], 's', window_start, 'c', 0)
end

if count + n > limit then
  redis.call('PEXPIRE', KEYS[1], reset_after)
  return {0, limit, math.max(0, limit - count), reset_after, reset_after}
end
count = count + n
redis.call('HSET', KEYS[1], 'c', count)
redis.call('PEXPIRE', KEYS[1], reset_after)
return {1, limit, limit - count, 0, reset_after}
`)

var slidingWindowScript = redis.NewScript(`
local limit  = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local n      = tonumber(ARGV[3])
local token  = ARGV[4]
local t   = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, now - window)
local count = redis.call('ZCARD', KEYS[1])

if count + n > limit then
  local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
  local retry = window
  if oldest[2] then retry = (tonumber(oldest[2]) + window) - now end
  if retry < 0 then retry = 0 end
  redis.call('PEXPIRE', KEYS[1], window)
  return {0, limit, math.max(0, limit - count), retry, window}
end
for i = 1, n do
  redis.call('ZADD', KEYS[1], now, token .. '-' .. i)
end
redis.call('PEXPIRE', KEYS[1], window)
return {1, limit, limit - (count + n), 0, window}
`)

var tokenBucketScript = redis.NewScript(`
local rate  = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local n     = tonumber(ARGV[3])
local t   = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local data   = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts     = tonumber(data[2])
if tokens == nil then tokens = burst; ts = now end

local elapsed = now - ts
if elapsed < 0 then elapsed = 0 end
tokens = math.min(burst, tokens + elapsed * rate)

local allowed = 0
local retry = 0
if tokens >= n then
  allowed = 1
  tokens = tokens - n
else
  retry = (n - tokens) / rate
end

redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
local fill = (burst - tokens) / rate
redis.call('PEXPIRE', KEYS[1], math.ceil((fill + 1) * 1000))
return {allowed, math.floor(burst), math.floor(tokens),
        math.floor(retry * 1000), math.floor(fill * 1000)}
`)

var gcraScript = redis.NewScript(`
local rate   = tonumber(ARGV[1])
local period = tonumber(ARGV[2])
local burst  = tonumber(ARGV[3])
local n      = tonumber(ARGV[4])
local emission     = period / rate
local increment    = emission * n
local burst_offset = emission * burst
local t   = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local tat = tonumber(redis.call('GET', KEYS[1]) or now)
if tat < now then tat = now end
local new_tat = tat + increment
local allow_at = new_tat - burst_offset
local diff = now - allow_at

if diff < -0.000000001 then
  return {0, math.floor(burst), 0,
          math.floor(-diff * 1000), math.floor((tat - now) * 1000)}
end
local reset = new_tat - now
redis.call('SET', KEYS[1], new_tat)
redis.call('PEXPIRE', KEYS[1], math.ceil(reset * 1000) + 1000)
return {1, math.floor(burst), math.floor(diff / emission),
        0, math.floor(reset * 1000)}
`)
