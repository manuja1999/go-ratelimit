# go-ratelimit

[![CI](https://github.com/manuja1999/go-ratelimit/actions/workflows/ci.yml/badge.svg)](https://github.com/manuja1999/go-ratelimit/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/manuja1999/go-ratelimit.svg)](https://pkg.go.dev/github.com/manuja1999/go-ratelimit)
[![Go Report Card](https://goreportcard.com/badge/github.com/manuja1999/go-ratelimit)](https://goreportcard.com/report/github.com/manuja1999/go-ratelimit)
![License](https://img.shields.io/badge/license-MIT-blue)

A distributed rate-limiting library for Go with four algorithms behind one interface,
pluggable in-memory and Redis backends, and ready-to-use Fiber & net/http middleware.
Redis decisions are a **single atomic Lua script**, so many instances share one correct
view with no read-modify-write races.

Ships with a small **API-gateway** service that demonstrates the library as a reverse proxy.

```go
store := ratelimit.NewRedisStore(rdb) // or ratelimit.NewMemoryStore()
limiter := ratelimit.NewTokenBucket(store, ratelimit.PerMinute(100))

res, err := limiter.Allow(ctx, userID)
if err == nil && !res.Allowed {
    // reject with 429; res.RetryAfter tells the client when to try again
}
```

---

## Why it's interesting

- **4 algorithms, 1 interface** — swap strategy without touching call sites.
- **Pluggable stores (DIP + ISP)** — small per-algorithm store interfaces; `MemoryStore`
  and `RedisStore` implement them all. Use memory for a single instance, Redis for many.
- **Distributed correctness** — every Redis decision is one atomic Lua script keyed off the
  server clock (`TIME`), so concurrent instances can't over-admit. Proven by an integration
  test that races 200 goroutines against a shared key and asserts the cap holds *exactly*.
- **Standard headers** — `RateLimit-Limit/Remaining/Reset` and `Retry-After`.
- **Fail-open or fail-closed** — choose availability vs. protection when the backend is down.
- **Fast** — ~1 allocation per decision (see benchmarks).

## Algorithms

| Algorithm | Accuracy | Burst | Memory | Best for |
|---|---|---|---|---|
| **Fixed window** | Approximate (boundary bursts) | — | Tiny (a counter) | Cheap coarse limits |
| **Sliding window (log)** | Exact | — | O(requests in window) | Precise limits, low rates |
| **Token bucket** | Smooth | Configurable | Tiny (2 fields) | General purpose APIs |
| **GCRA** | Smoothest (paces requests) | Configurable | Tiny (1 timestamp) | Traffic shaping / fairness |

## Install

```bash
go get github.com/manuja1999/go-ratelimit
```

## Usage

### Library

```go
import ratelimit "github.com/manuja1999/go-ratelimit"

store := ratelimit.NewMemoryStore()
limiter := ratelimit.NewSlidingWindow(store, ratelimit.Limit{Rate: 100, Period: time.Minute})

res, _ := limiter.Allow(ctx, "user-42")
// res.Allowed, res.Remaining, res.RetryAfter, res.ResetAfter
```

Runnable example: [`examples/basic`](examples/basic/main.go) — `make example`.

### Fiber middleware

```go
import "github.com/manuja1999/go-ratelimit/middleware"

app.Use(middleware.Fiber(middleware.FiberConfig{
    Limiter: ratelimit.NewTokenBucket(store, ratelimit.PerMinute(100)),
    KeyFunc: func(c *fiber.Ctx) string { return c.IP() }, // or an API key / user id
    FailOpen: false,
}))
```

A `net/http` adapter (`middleware.HTTP`) is included too.

---

## Distributed correctness

The classic bug is a read-modify-write race: two instances both read "3 used", both allow,
and the limit is exceeded. This library avoids it by pushing the whole decision into the
store as one atomic operation — a Lua script on Redis:

```mermaid
flowchart LR
  A[Instance A] -->|EVAL script| R[(Redis)]
  B[Instance B] -->|EVAL script| R
  C[Instance C] -->|EVAL script| R
  R -->|allowed + remaining + retry_after| A & B & C
  note[Each script: read state, decide, write, expire — atomically]
```

## Benchmarks

In-memory store, one decision per op (Intel i5-8250U, Go 1.24):

```
BenchmarkFixedWindow-8      3,641,733    317 ns/op    15 B/op   1 allocs/op
BenchmarkTokenBucket-8      1,967,768    610 ns/op    15 B/op   1 allocs/op
BenchmarkGCRA-8             1,533,106    727 ns/op    15 B/op   1 allocs/op
BenchmarkSlidingWindow-8    1,695,783    923 ns/op    37 B/op   1 allocs/op
```

Reproduce with `make bench`.

---

## Demo gateway

A reverse proxy that rate-limits then forwards to an upstream:

```bash
make compose-up   # gateway :8080  ->  demo upstream, limits stored in Redis

# 5 requests / 10s (sliding window) per IP in the demo config:
for i in $(seq 1 7); do curl -s -o /dev/null -w "%{http_code} " localhost:8080/; done
# 200 200 200 200 200 429 429
```

Configured via env: `UPSTREAM_URL`, `REDIS_ADDR` (omit → in-memory), `ALGORITHM`
(`token_bucket|sliding_window|fixed_window|gcra`), `RATE`, `PERIOD`, `BURST`,
`KEY_BY` (`ip|header`), `KEY_HEADER`, `FAIL_OPEN`.

## Testing

- Unit tests: deterministic per-algorithm behaviour via an injectable clock, plus a
  concurrency test asserting exactly `N` admitted under 500 racing goroutines (`-race`).
- Integration tests (`-tags=integration`): all algorithms against a real Redis, including a
  distributed-correctness race. `make test-integration` (needs `REDIS_ADDR`).
- CI: vet, race tests, Redis integration, benchmark smoke, golangci-lint, govulncheck, image build.

## Design notes & trade-offs

- The `Store` interface is split into small per-algorithm interfaces (ISP). This grows as
  algorithms are added, but each limiter depends only on the one method it uses.
- `MemoryStore` reclaims state lazily (call `Purge` for long-lived, high-cardinality keys);
  `RedisStore` relies on key TTLs. Memory is for single instances/tests; Redis for production.
- `RedisStore` takes a `redis.UniversalClient`, so it works with a standalone server **or a
  Redis Cluster**.
- GCRA uses a tiny epsilon so exact-boundary decisions are stable against float rounding.

## Roadmap

- Cost-weighted requests (`AllowN`) surfaced in the middleware
- Adaptive limits (adjust to backend load)
- gRPC interceptor adapter
- Prometheus metrics per key/route

## License

MIT
