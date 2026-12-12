// Package middleware provides HTTP middleware used by the hisops
// service. The ratelimit subpackage wraps the global http mux with a
// two-level token bucket:
//
//   - a process-wide global bucket that guards every accepted request
//     against DoS-style floods;
//   - a per-path-prefix bucket that tightens (or loosens) the limit
//     for high-cost routes (e.g. /api/audit) and protects upstream-
//     facing receivers (e.g. /webhook/*) from being saturated by a
//     single misbehaving caller.
//
// On overflow the middleware short-circuits the chain with a 429,
// sets a Retry-After header (in seconds, rounded up to ≥1), and emits
// a JSON error body. The handler remains unaware of rate limiting:
// callers can opt-in by wrapping their mux with Handler().
//
// This file is intentionally free of external deps: a hand-rolled
// token bucket (same shape as internal/ratelimit) keeps the
// middleware unit-testable without spinning up a network and avoids
// the golang.org/x/time/rate dependency in an environment where the
// module proxy is unreachable.
package middleware

import (
	"encoding/json"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// RateLimitConfig describes a single bucket: refill rate (req/s) and
// burst capacity. rps<=0 disables the rule (Allow always returns true).
type RateLimitConfig struct {
	RPS   float64 `yaml:"rps"   json:"rps"`
	Burst int     `yaml:"burst" json:"burst"`
}

// PathRule pairs a URL path prefix with a RateLimitConfig. The first
// match (longest prefix) wins; see Manager.match.
type PathRule struct {
	Prefix string         `yaml:"prefix" json:"prefix"`
	Limit  RateLimitConfig `yaml:",inline" json:"limit"`
}

// Config is the YAML-friendly shape. Default() returns the values the
// service ships with: 100 rps global, /webhook/* 10 rps, /api/* 50
// rps, /api/audit 5 rps.
type Config struct {
	Global  RateLimitConfig `yaml:"global"   json:"global"`
	Enabled bool            `yaml:"enabled"  json:"enabled"`
	Rules   []PathRule      `yaml:"rules"    json:"rules"`
}

// Default returns the production default config. The numbers match
// the spec in task #22 of the ChaosForge round.
func Default() Config {
	return Config{
		Enabled: true,
		Global:  RateLimitConfig{RPS: 100, Burst: 200},
		Rules: []PathRule{
			{Prefix: "/api/audit", Limit: RateLimitConfig{RPS: 5, Burst: 10}},
			{Prefix: "/api/",      Limit: RateLimitConfig{RPS: 50, Burst: 100}},
			{Prefix: "/webhook/",  Limit: RateLimitConfig{RPS: 10, Burst: 20}},
		},
	}
}

// bucket is the token-bucket primitive. Tokens refill continuously
// up to Burst; each Allow() consumes one. The math is float64 under a
// mutex — cheap enough for the few thousand rps we expect and far
// simpler than pulling in golang.org/x/time/rate.
type bucket struct {
	mu         sync.Mutex
	rate       float64
	burst      float64
	tokens     float64
	lastRefill time.Time
}

func newBucket(rps float64, burst int) *bucket {
	b := &bucket{
		rate:       rps,
		burst:      float64(burst),
		tokens:     float64(burst),
		lastRefill: time.Now(),
	}
	if b.rate <= 0 {
		b.burst = 0
	}
	return b
}

// allow returns true if a token is available, false otherwise. The
// returned float is the remaining token count after the call (or
// before, when rejected — useful for the audit row).
func (b *bucket) allow() (bool, float64) {
	if b.rate <= 0 {
		return true, b.burst
	}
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
	if b.tokens >= 1 {
		b.tokens--
		return true, b.tokens
	}
	return false, b.tokens
}

// retryAfter returns the wall-clock duration until the next token is
// available. The minimum is 1 second because HTTP/1.1 Retry-After
// only deals in whole seconds.
func (b *bucket) retryAfter() time.Duration {
	if b.rate <= 0 {
		return time.Second
	}
	// 1 - tokens tells us how much of a token we are short; dividing
	// by rps gives the time until refill.
	short := 1.0 - b.tokens
	if short <= 0 {
		return time.Second
	}
	d := time.Duration(short / b.rate * float64(time.Second))
	if d < time.Second {
		d = time.Second
	}
	return d
}

// Manager owns the global bucket and the per-prefix buckets. It is
// safe for concurrent use; reloads atomically swap the rule set
// (bucket instances are immutable from the manager's perspective).
type Manager struct {
	mu     sync.RWMutex
	cfg    Config
	global *bucket
	rules  []compiledRule
}

type compiledRule struct {
	prefix string
	bucket *bucket
}

// NewManager builds a Manager from cfg. A nil cfg is replaced with
// Default() so callers can simply call NewManager(nil) in tests.
func NewManager(cfg *Config) *Manager {
	if cfg == nil {
		d := Default()
		cfg = &d
	}
	m := &Manager{cfg: *cfg}
	m.recompileLocked()
	return m
}

func (m *Manager) recompileLocked() {
	m.global = newBucket(m.cfg.Global.RPS, m.cfg.Global.Burst)
	rules := make([]compiledRule, 0, len(m.cfg.Rules))
	for _, r := range m.cfg.Rules {
		if r.Prefix == "" {
			continue
		}
		rules = append(rules, compiledRule{
			prefix: r.Prefix,
			bucket: newBucket(r.Limit.RPS, r.Limit.Burst),
		})
	}
	// Sort by descending prefix length so the longest match wins.
	// Stable for the rare tie so the first declared rule stays first.
	for i := 1; i < len(rules); i++ {
		for j := i; j > 0 && len(rules[j].prefix) > len(rules[j-1].prefix); j-- {
			rules[j], rules[j-1] = rules[j-1], rules[j]
		}
	}
	m.rules = rules
}

// match returns the most specific matching prefix rule, or nil if the
// path is not covered by any rule. The check is "has prefix" — both
// "/api/audit" and "/api/audit/" hit the same rule.
func (m *Manager) match(path string) *compiledRule {
	for i := range m.rules {
		if strings.HasPrefix(path, m.rules[i].prefix) {
			return &m.rules[i]
		}
	}
	return nil
}

// Snapshot returns a defensive copy of the active config. Used by
// /api/* introspection and by tests.
func (m *Manager) Snapshot() Config {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.cfg
}

// Handler returns the http middleware. The optional onLimit callback
// fires once per rejected request with the matched path, the
// remaining-token count on the limiting bucket, and the client IP.
// main.go uses it to write the audit row; tests can leave it nil.
func (m *Manager) Handler(next http.Handler, onLimit func(path, ip string, remaining float64, retryAfter time.Duration)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.mu.RLock()
		enabled := m.cfg.Enabled
		var rule *compiledRule
		if enabled {
			rule = m.match(r.URL.Path)
		}
		var gb *bucket
		if enabled {
			gb = m.global
		}
		m.mu.RUnlock()

		if !enabled {
			next.ServeHTTP(w, r)
			return
		}

		// Path-level check first (more specific), then the global
		// bucket. Either failure produces a 429.
		if rule != nil {
			ok, remaining := rule.bucket.allow()
			if !ok {
				retry := rule.bucket.retryAfter()
				m.reject(w, r, remaining, retry)
				if onLimit != nil {
					onLimit(r.URL.Path, clientIP(r), remaining, retry)
				}
				return
			}
		}
		if gb != nil {
			ok, remaining := gb.allow()
			if !ok {
				retry := gb.retryAfter()
				m.reject(w, r, remaining, retry)
				if onLimit != nil {
					onLimit(r.URL.Path, clientIP(r), remaining, retry)
				}
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// reject writes the 429 response. The body is a small JSON object so
// the dashboard / curl can grep the reason without parsing text.
func (m *Manager) reject(w http.ResponseWriter, r *http.Request, remaining float64, retry time.Duration) {
	retrySec := int(retry.Seconds())
	if retrySec < 1 {
		retrySec = 1
	}
	w.Header().Set("Retry-After", strconv.Itoa(retrySec))
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-RateLimit-Remaining", strconv.FormatFloat(remaining, 'f', 2, 64))
	w.WriteHeader(http.StatusTooManyRequests)
	body := map[string]any{
		"err":         "rate_limited",
		"path":        r.URL.Path,
		"retry_after": retrySec,
	}
	_ = json.NewEncoder(w).Encode(body)
}

// clientIP returns the best-effort client IP. We honor X-Forwarded-For
// (first hop) when present, falling back to RemoteAddr. The header
// trust model is documented in main.go: the service is meant to sit
// behind a trusted reverse proxy in production; in dev / test the
// XFF is just the local address.
func clientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		if i := strings.IndexByte(xff, ','); i >= 0 {
			return strings.TrimSpace(xff[:i])
		}
		return strings.TrimSpace(xff)
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// Wrap is a small sugar: NewManager(cfg).Handler(next, nil). The
// tests use it to keep call sites short.
func Wrap(next http.Handler, cfg *Config) http.Handler {
	return NewManager(cfg).Handler(next, nil)
}
