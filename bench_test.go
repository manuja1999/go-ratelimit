package ratelimit_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	ratelimit "github.com/manuja1999/go-ratelimit"
)

func benchmarkAlgo(b *testing.B, name string) {
	ctx := context.Background()
	store := ratelimit.NewMemoryStore()
	lim := buildLimiter(name, store, ratelimit.Limit{Rate: 1_000_000, Period: time.Second, Burst: 1_000_000})

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			// vary keys a little to exercise the map
			_, _ = lim.Allow(ctx, "user-"+strconv.Itoa(i%1024))
			i++
		}
	})
}

func BenchmarkFixedWindow(b *testing.B)   { benchmarkAlgo(b, "fixed_window") }
func BenchmarkSlidingWindow(b *testing.B) { benchmarkAlgo(b, "sliding_window") }
func BenchmarkTokenBucket(b *testing.B)   { benchmarkAlgo(b, "token_bucket") }
func BenchmarkGCRA(b *testing.B)          { benchmarkAlgo(b, "gcra") }
