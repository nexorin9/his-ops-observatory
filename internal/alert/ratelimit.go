// Package alert — ratelimit.go: in-memory token bucket for outbound
// alert delivery.
//
// The Feishu webhook accepts ~100 QPS per robot, but a single detect
// tick can fire dozens of alerts in a burst (a degraded channel taking
// out 6 kiosks at once). We cap outbound delivery at 10 rps with a
// small burst so a single episode does not trip Feishu's rate limiter
// and trigger a self-DOS loop. The bucket is per-process and only
// guards the alert path; the in-process ratelimit.Middleware on
// /webhook/* is the inbound counterpart.
//
// Implementation is deliberately stdlib-only — no golang.org/x/time/
// rate. The math is trivial, the cost of a single mutex+condvar per
// Allow() is invisible against the 30-100ms POST it gates, and keeping
// the dep graph lean (go.mod only carries modernc.org/sqlite) matters
// more than a few extra µs here.
package alert

import (
	"sync"
	"time"
)

// TokenBucket is a non-blocking token bucket. Allow() returns true
// when a token is available and refills the bucket lazily based on
// elapsed time. Safe for concurrent use.
type TokenBucket struct {
	mu         sync.Mutex
	rate       float64 // tokens per second
	burst      float64 // max bucket size
	tokens     float64
	lastRefill time.Time
}

// NewTokenBucket returns a bucket of `burst` tokens, refilling at
// `rate` tokens per second. Both must be > 0. The bucket starts full
// so the first request after construction always succeeds.
func NewTokenBucket(rate, burst float64) *TokenBucket {
	if rate <= 0 || burst <= 0 {
		// Defensive: a misconfigured bucket should never silently
		// drop all traffic, so default to a generous shape.
		rate = 10
		burst = 20
	}
	return &TokenBucket{
		rate:       rate,
		burst:      burst,
		tokens:     burst,
		lastRefill: time.Now(),
	}
}

// Allow consumes one token if available, returning true. Returns
// false when the bucket is empty. Non-blocking.
func (b *TokenBucket) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	elapsed := now.Sub(b.lastRefill).Seconds()
	if elapsed > 0 {
		b.tokens += elapsed * b.rate
		if b.tokens > b.burst {
			b.tokens = b.burst
		}
		b.lastRefill = now
	}
	if b.tokens >= 1.0 {
		b.tokens -= 1.0
		return true
	}
	return false
}

// Wait blocks up to maxWait for a token. Returns true on success.
// Useful at startup when the bucket is empty but the first alert
// must not be dropped silently.
func (b *TokenBucket) Wait(maxWait time.Duration) bool {
	deadline := time.Now().Add(maxWait)
	for {
		if b.Allow() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		// sleep a fraction of the inter-token interval; 1ms is fine
		// at 10 rps (100ms inter-token).
		time.Sleep(time.Millisecond)
	}
}
