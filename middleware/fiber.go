// Package middleware provides HTTP middleware adapters for the ratelimit library.
package middleware

import (
	"math"
	"strconv"

	"github.com/gofiber/fiber/v2"

	ratelimit "github.com/manuja1999/go-ratelimit"
)

// FiberKeyFunc derives the rate-limit key from a request (e.g. IP, API key, user).
type FiberKeyFunc func(c *fiber.Ctx) string

// FiberConfig configures the Fiber middleware.
type FiberConfig struct {
	Limiter ratelimit.Limiter
	// KeyFunc selects the limit bucket; defaults to client IP.
	KeyFunc FiberKeyFunc
	// FailOpen allows requests through when the store errors (e.g. Redis down).
	// Defaults to false (fail closed).
	FailOpen bool
	// Skip lets a request bypass rate limiting entirely (e.g. health checks).
	Skip func(c *fiber.Ctx) bool
}

// Fiber returns a rate-limiting middleware. It sets RateLimit-* headers and
// responds 429 with Retry-After when the limit is exceeded.
func Fiber(cfg FiberConfig) fiber.Handler {
	keyFn := cfg.KeyFunc
	if keyFn == nil {
		keyFn = func(c *fiber.Ctx) string { return c.IP() }
	}

	return func(c *fiber.Ctx) error {
		if cfg.Skip != nil && cfg.Skip(c) {
			return c.Next()
		}

		res, err := cfg.Limiter.Allow(c.UserContext(), keyFn(c))
		if err != nil {
			if cfg.FailOpen {
				return c.Next()
			}
			return fiber.NewError(fiber.StatusServiceUnavailable, "rate limiter unavailable")
		}

		c.Set("RateLimit-Limit", strconv.Itoa(res.Limit))
		c.Set("RateLimit-Remaining", strconv.Itoa(res.Remaining))
		c.Set("RateLimit-Reset", strconv.Itoa(int(math.Ceil(res.ResetAfter.Seconds()))))

		if !res.Allowed {
			c.Set("Retry-After", strconv.Itoa(int(math.Ceil(res.RetryAfter.Seconds()))))
			return fiber.NewError(fiber.StatusTooManyRequests, "rate limit exceeded")
		}
		return c.Next()
	}
}
