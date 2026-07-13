package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	ratelimit "github.com/manuja1999/go-ratelimit"
	"github.com/manuja1999/go-ratelimit/middleware"
)

func TestHTTP_AllowsThenRateLimits(t *testing.T) {
	store := ratelimit.NewMemoryStore()
	lim := ratelimit.NewFixedWindow(store, ratelimit.Limit{Rate: 2, Period: time.Hour})

	handler := middleware.HTTP(middleware.HTTPConfig{Limiter: lim})(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	)

	do := func() *httptest.ResponseRecorder {
		rr := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		handler.ServeHTTP(rr, req)
		return rr
	}

	for i := 0; i < 2; i++ {
		if rr := do(); rr.Code != http.StatusOK {
			t.Fatalf("request %d: got %d, want 200", i+1, rr.Code)
		}
	}

	rr := do()
	if rr.Code != http.StatusTooManyRequests {
		t.Fatalf("3rd request: got %d, want 429", rr.Code)
	}
	if rr.Header().Get("Retry-After") == "" {
		t.Fatal("expected Retry-After header on 429")
	}
	if rr.Header().Get("RateLimit-Limit") != "2" {
		t.Fatalf("RateLimit-Limit = %q, want 2", rr.Header().Get("RateLimit-Limit"))
	}
}
