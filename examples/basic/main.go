// Command basic demonstrates using the ratelimit library directly (no HTTP).
package main

import (
	"context"
	"fmt"

	ratelimit "github.com/manuja1999/go-ratelimit"
)

func main() {
	ctx := context.Background()

	// Allow 5 requests per second, backed by an in-memory store.
	store := ratelimit.NewMemoryStore()
	limiter := ratelimit.NewTokenBucket(store, ratelimit.PerSecond(5))

	for i := 1; i <= 8; i++ {
		res, err := limiter.Allow(ctx, "user-42")
		if err != nil {
			panic(err)
		}
		status := "ALLOW"
		if !res.Allowed {
			status = fmt.Sprintf("DENY (retry in %s)", res.RetryAfter)
		}
		fmt.Printf("request %d: %-8s remaining=%d\n", i, status, res.Remaining)
	}
}
