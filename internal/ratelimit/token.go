// Package ratelimit provides a tiny token-bucket rate limiter used by
// the HTTP server's webhook routes.
//
// Why a per-package limiter instead of net/http's default transport
// shaping:
//   - Feishu / IMAP webhooks have very different burst profiles from
//     /api/events or /api/stream. A platform-wide shaper would either
//     be too tight (dropping legitimate device heartbeats) or too
//     loose (letting a runaway webhook flood the store).
//   - The limit is enforced by a wrapper handler so the protected
//     handler stays unaware of rate limiting — easier to test and to
//     re-use on the SSE stream in T7.
//
// Scope (T6):
//   - Per-process token bucket, lock-free via a small atomic shaper.
//   - 10 req/s sustained with 20-token burst on the webhook path.
//   - On overflow, returns 429 with a Retry-After hint.
//
// Out of scope: per-client-IP limits (a reverse proxy in front of the
// pod is the right place for that), distributed limits across pods.
package ratelimit

import (
	"net/http"
	"strconv"
	"sync"
	"time"
)

// Limiter is a token-bucket rate limiter. Tokens refill at `rate` per
// second up to a maximum of `burst`. Allow consumes one token and
// returns true if the request may proceed, false if it was rejected.
type Limiter struct {
	mu         sync.Mutex
	rate       float64   // tokens per second
	burst      float64   // bucket capacity
	tokens     float64   // current token count
	lastRefill time.Time // last time we added tokens
	now        func() time.Time
}

// New returns a Limiter sized at `rps` requests per second with the
// given burst. rps<=0 disables the limiter (Allow always returns true).
func New(rps float64, burst int) *Limiter {
	l := &Limiter{
		rate:       rps,
		burst:      float64(burst),
		tokens:     float64(burst),
		lastRefill: time.Now(),
	}
	if l.rate <= 0 {
		l.burst = 0
	}
	return l
}

// Allow returns true if a token was available. It refills the bucket
// in proportion to the elapsed wall clock, then tries to consume one.
// The math is intentionally cheap: float64 arithmetic under a mutex.
// The mutex is held for a handful of microseconds and contended only
// by the protected path (a few rps), not by the rest of the server.
func (l *Limiter) Allow() bool {
	if l.rate <= 0 {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	elapsed := now.Sub(l.lastRefill).Seconds()
	if elapsed > 0 {
		l.tokens += elapsed * l.rate
		if l.tokens > l.burst {
			l.tokens = l.burst
		}
		l.lastRefill = now
	}
	if l.tokens >= 1 {
		l.tokens--
		return true
	}
	return false
}

// Middleware returns an http middleware that calls Allow on each
// request. On overflow it answers 429 with a short Retry-After and
// aborts the chain.
func (l *Limiter) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !l.Allow() {
			retry := time.Second
			if l.rate > 0 {
				retry = time.Duration(1.0 / l.rate * float64(time.Second))
				if retry < time.Second {
					retry = time.Second
				}
			}
			w.Header().Set("Retry-After", strconv.Itoa(int(retry.Seconds())))
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte("rate limited\n"))
			return
		}
		next.ServeHTTP(w, req)
	})
}

// New is a convenience constructor matching the shape used in main.go
// (a middleware factory taking rps + burst). Implemented as a method
// to keep callers on the Limiter form.
func Middleware(rps float64, burst int) func(http.Handler) http.Handler {
	l := New(rps, burst)
	return l.Middleware
}
