package middleware

import (
	"math"
	"net"
	"net/http"
	"strconv"

	ratelimit "github.com/manuja1999/go-ratelimit"
)

// HTTPKeyFunc derives the rate-limit key from an *http.Request.
type HTTPKeyFunc func(r *http.Request) string

// HTTPConfig configures the net/http middleware.
type HTTPConfig struct {
	Limiter  ratelimit.Limiter
	KeyFunc  HTTPKeyFunc
	FailOpen bool
	Skip     func(r *http.Request) bool
}

// HTTP wraps a handler with rate limiting for the standard net/http stack.
func HTTP(cfg HTTPConfig) func(http.Handler) http.Handler {
	keyFn := cfg.KeyFunc
	if keyFn == nil {
		keyFn = clientIP
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if cfg.Skip != nil && cfg.Skip(r) {
				next.ServeHTTP(w, r)
				return
			}

			res, err := cfg.Limiter.Allow(r.Context(), keyFn(r))
			if err != nil {
				if cfg.FailOpen {
					next.ServeHTTP(w, r)
					return
				}
				http.Error(w, "rate limiter unavailable", http.StatusServiceUnavailable)
				return
			}

			h := w.Header()
			h.Set("RateLimit-Limit", strconv.Itoa(res.Limit))
			h.Set("RateLimit-Remaining", strconv.Itoa(res.Remaining))
			h.Set("RateLimit-Reset", strconv.Itoa(int(math.Ceil(res.ResetAfter.Seconds()))))

			if !res.Allowed {
				h.Set("Retry-After", strconv.Itoa(int(math.Ceil(res.RetryAfter.Seconds()))))
				http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}
