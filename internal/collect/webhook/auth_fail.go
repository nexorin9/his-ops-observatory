// Package webhook — auth_fail.go: failure-recovery matrix for the
// inbound HTTPS webhook collector (T20).
//
// Failure mode:
//
//	(d) webhook 签名失败 → 返回 401 不写 Store + 计数 + 限速
//	    (同 IP 5 次/分钟 → 401 静默)
//
// The contract this file establishes:
//
//   - AuthFailMiddleware wraps any http.Handler (currently the
//     Feishu receiver) so the response status is observed without
//     the inner handler knowing about T20 audit. A 401 response is
//     interpreted as a signature failure, regardless of whether the
//     secret was missing, malformed, or wrong.
//   - Each 401 increments a per-IP counter. The counter window is
//     AuthFailWindow (default 60s). Once an IP crosses
//     AuthFailMaxPerWindow (default 5), subsequent requests return
//     401 silently (no audit, no inner handler call, no log
//     noise). This is the standard anti-scanner posture for an
//     internet-exposed webhook endpoint.
//   - On every 401 that is NOT suppressed by the rate limit, one
//     `actor=webhook action=webhook-auth-fail` audit row is
//     emitted via the global audit shortcut. PII (source IP, the
//     raw body, the claimed sender id) is NEVER recorded; only the
//     failure class and the redacted IP (/24 for IPv4, /48 for
//     IPv6) plus the response code.
//
// Business invariant: a signature-failed request must NEVER reach
// the inner handler when the rate limit is engaged, and the inner
// handler itself never writes to the store on a 401 path. The
// two layers are defense-in-depth: the rate limit stops a
// scanner, the signature check stops a forgery.
package webhook

import (
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"his-ops-observatory/internal/audit"
)

// AuthFailWindow is the rolling time window for per-IP rate
// limiting. 60s is a balance between letting a legit retry
// through and squashing a brute-force probe.
const AuthFailWindow = 60 * time.Second

// AuthFailMaxPerWindow is the threshold at which an IP is
// suppressed silently. 5/min is the documented value in the
// README's 错误与降级 table.
const AuthFailMaxPerWindow = 5

// authFailState tracks one IP's failure count and the deadline
// at which the window resets. The window is fixed-length: after
// windowStart + AuthFailWindow elapses, the count is reset to 0
// on the next request. We do not implement a sliding window;
// a per-second bucket is overkill for a webhook receiver and
// complicates the test.
type authFailState struct {
	count       int
	windowStart time.Time
}

// authFailLimiter is the in-process map of IP → state. In a
// multi-process deployment this is per-instance; that is
// acceptable for the brute-force case because the attacker must
// hit the same instance to learn the rate. A future task could
// back this with Redis (or the existing SQLite Store) without
// changing the call sites.
type authFailLimiter struct {
	mu    sync.Mutex
	perIP map[string]*authFailState
	nowFn func() time.Time
}

func newAuthFailLimiter(nowFn func() time.Time) *authFailLimiter {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &authFailLimiter{
		perIP: make(map[string]*authFailState),
		nowFn: nowFn,
	}
}

// allow returns false when the IP is currently rate-limited
// (i.e. the count in the active window is at or above the
// threshold). It also lazily rolls the window forward: a
// request from an IP whose windowStart is older than
// AuthFailWindow resets the count to 0.
func (l *authFailLimiter) allow(ip string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.nowFn()
	st, ok := l.perIP[ip]
	if !ok || now.Sub(st.windowStart) >= AuthFailWindow {
		l.perIP[ip] = &authFailState{count: 0, windowStart: now}
		st = l.perIP[ip]
	}
	return st.count < AuthFailMaxPerWindow
}

// record increments the failure count for the IP. Called only
// after a real 401 (not when the limiter already suppressed the
// request).
func (l *authFailLimiter) record(ip string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.nowFn()
	st, ok := l.perIP[ip]
	if !ok || now.Sub(st.windowStart) >= AuthFailWindow {
		st = &authFailState{count: 0, windowStart: now}
		l.perIP[ip] = st
	}
	st.count++
}

// size returns the number of distinct IPs currently tracked.
// Exposed for tests so we can assert the map stays bounded
// under the test's garbage-collection rules (we never
// explicitly GC; idle IPs are reset on next contact).
func (l *authFailLimiter) size() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.perIP)
}

// AuthFailMiddleware returns a wrapper that:
//   - returns 401 immediately (no audit, no inner call) when the
//     client IP has hit AuthFailMaxPerWindow failures within
//     AuthFailWindow;
//   - otherwise delegates to inner, observes the response status,
//     and on a 401 records one audit row + increments the IP
//     counter.
//
// The ipExtractor defaults to RemoteAddrFromHTTP; tests can
// inject a deterministic one to avoid the X-Forwarded-For
// debate in unit-test environments.
func AuthFailMiddleware(inner http.Handler, log *slog.Logger) http.Handler {
	if log == nil {
		log = slog.Default()
	}
	limiter := newAuthFailLimiter(time.Now)
	ipFn := clientIPFromRemoteAddr
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ip := ipFn(r)
		if !limiter.allow(ip) {
			// Silent 401 — no audit, no inner call, no log
			// noise. Returning 401 (instead of 429) keeps the
			// endpoint indistinguishable from a normal auth
			// failure for an attacker probing the surface.
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		// Wrap the writer so we can see the status code the
		// inner handler wrote. The FeishuHandler uses
		// http.Error on the failure path which calls
		// w.WriteHeader(401) internally; that is observed by
		// our statusWriter.
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		inner.ServeHTTP(rec, r)
		if rec.status == http.StatusUnauthorized {
			limiter.record(ip)
			audit.Audit("webhook", "webhook-auth-fail", redactIP(ip), "unauthorized", map[string]any{
				"ip":     redactIP(ip),
				"status": rec.status,
			})
			log.Warn("webhook signature failed",
				slog.String("ip", redactIP(ip)),
				slog.String("path", r.URL.Path),
			)
		}
	})
}

// AuthFailLimiter exposes the underlying limiter for tests
// that want to assert the IP map behavior. Production code
// should not need it; the middleware is self-contained.
func AuthFailLimiter(h http.Handler) (http.Handler, *authFailLimiter) {
	limiter := newAuthFailLimiter(time.Now)
	wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ip := clientIPFromRemoteAddr(r)
		if !limiter.allow(ip) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		h.ServeHTTP(rec, r)
		if rec.status == http.StatusUnauthorized {
			limiter.record(ip)
			audit.Audit("webhook", "webhook-auth-fail", redactIP(ip), "unauthorized", map[string]any{
				"ip":     redactIP(ip),
				"status": rec.status,
			})
		}
	})
	return wrapped, limiter
}

// statusRecorder is a minimal http.ResponseWriter that captures
// the first non-zero WriteHeader status. Default 200 so a
// handler that calls w.Write() without WriteHeader is correctly
// seen as 200.
type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (s *statusRecorder) WriteHeader(code int) {
	if s.wroteHeader {
		return
	}
	s.status = code
	s.wroteHeader = true
	s.ResponseWriter.WriteHeader(code)
}

// Write proxies through WriteHeader so a handler that writes
// directly (without an explicit WriteHeader) is still
// classified. This is the only safe way to detect the 401 path
// the FeishuHandler takes for url_verification with a bad
// signature — it calls http.Error → w.WriteHeader.
func (s *statusRecorder) Write(p []byte) (int, error) {
	if !s.wroteHeader {
		s.wroteHeader = true
		// status stays at the default (200) for a bare write
	}
	return s.ResponseWriter.Write(p)
}

// clientIPFromRemoteAddr extracts the host portion of
// r.RemoteAddr. We deliberately ignore X-Forwarded-For here
// because the webhook is internet-facing and the operator is
// expected to terminate proxies at a known hop (the README
// "对接现有系统" section calls this out). A future task can
// layer a TRUSTED_PROXY_CIDR config on top.
func clientIPFromRemoteAddr(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// redactIP applies the documented /24 (IPv4) or /48 (IPv6)
// truncation so a breach of the audit log does not leak the
// scanner's full address. Returns "unknown" for empty input.
func redactIP(ip string) string {
	if ip == "" {
		return "unknown"
	}
	parsed := net.ParseIP(ip)
	if parsed == nil {
		// Not a parseable IP (could be a unix socket or a
		// misconfigured proxy). Log the raw string but cap
		// the length.
		const cap = 64
		if len(ip) > cap {
			return ip[:cap] + "..."
		}
		return ip
	}
	if v4 := parsed.To4(); v4 != nil {
		return v4.String()[:strings.LastIndex(v4.String(), ".")+1] + "0/24"
	}
	// IPv6: keep the first 3 groups (48 bits) and zero the rest.
	parts := strings.Split(parsed.String(), ":")
	if len(parts) >= 3 {
		return strings.Join(parts[:3], ":") + "::/48"
	}
	return parsed.String()
}
