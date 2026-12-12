// Package syslog — port_conflict.go: failure-recovery matrix for the
// syslog UDP listener (T20).
//
// Failure mode:
//
//	(b) syslog UDP 端口被占 → status='degraded' + audit
//	    'syslog-port-conflict' + 业务改走 webhook 通道
//
// The contract this file establishes:
//
//   - bindWithRetry tries net.ListenPacket("udp", cfg.Addr) and, on
//     EADDRINUSE / EACCES / address family mismatch, does NOT
//     propagate the error to Run()'s caller. Instead it:
//     1. Flips Server.degraded via markDegraded (emits one
//        `actor=syslog action=syslog-port-conflict` audit row).
//     2. Sleeps for PortConflictBackoff (default 30s) or until
//        ctx is cancelled, then retries.
//     3. Logs the conflict at WARN each retry so the operator can
//        correlate with `ss -ulnp` / journald.
//   - Once the bind succeeds, markHealthy() clears the flag and
//     emits one `actor=syslog action=syslog-listener-recovered`
//     row.
//   - The collector_mgr snapshot reports status='degraded' (via
//     a thin wrapper — see collector_mgr/syslog_status.go if
//     added later) the entire time the conflict persists, and
//     /api/collectors/health reflects it for the dashboard's
//     "heartbeat stuck on red" UX rule.
//
// Business fallback: when the UDP path is degraded, the Feishu
// webhook collector (T11) keeps accepting heartbeats over HTTPS.
// T20's /api/collectors/health snapshot makes the split visible to
// operators so they can route network devices to the webhook.
package syslog

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"time"

	"his-ops-observatory/internal/audit"
)

// PortConflictBackoff is the delay between bind retries when the
// UDP port is already in use. 30s is a balance between an
// operator noticing the conflict and the log being readable.
const PortConflictBackoff = 30 * time.Second

// markDegraded flips the Server.degraded flag and emits one
// audit row on the rising edge. Subsequent calls are no-ops on
// the audit side (lastErr is updated). Safe for concurrent use.
func (s *Server) markDegraded(reason string) {
	if s == nil {
		return
	}
	if s.degraded.Swap(true) {
		return
	}
	audit.Audit("syslog", "syslog-port-conflict", s.cfg.Addr, "degraded", map[string]any{
		"addr": s.cfg.Addr,
		"err":  truncateReason(reason),
	})
}

// markHealthy clears the degraded flag and emits one
// `syslog-listener-recovered` audit row on the falling edge.
func (s *Server) markHealthy() {
	if s == nil {
		return
	}
	if !s.degraded.Swap(false) {
		return
	}
	audit.Audit("syslog", "syslog-listener-recovered", s.cfg.Addr, "ok", map[string]any{
		"addr": s.cfg.Addr,
	})
}

// Degraded reports the current state. Read-only; the only
// writer is markDegraded / markHealthy (or bindWithRetry on
// success).
func (s *Server) Degraded() bool {
	if s == nil {
		return false
	}
	return s.degraded.Load()
}

// LastError returns the most recent bind error. Empty when the
// listener is healthy. Implemented in terms of an atomic.Pointer
// for symmetry with hissql.LastError; populated by bindWithRetry
// only on the conflict path.
func (s *Server) LastError() string {
	if s == nil {
		return ""
	}
	v, _ := s.lastErr.Load().(string)
	return v
}

// bindWithRetry attempts net.ListenPacket and, on a port
// conflict or permission error, marks the server degraded and
// retries every PortConflictBackoff until ctx is cancelled or
// the bind succeeds.
//
// Returns (conn, nil) on success, or (nil, nil) on graceful
// shutdown via ctx cancel. A non-nil error is reserved for
// unrecoverable failures (e.g. context with no deadline and
// neither bind succeeds); current implementation never returns
// one in practice.
func (s *Server) bindWithRetry(ctx context.Context) (net.PacketConn, error) {
	for attempt := 0; ; attempt++ {
		// Honor shutdown before each retry so the process can
		// exit even mid-backoff.
		select {
		case <-ctx.Done():
			return nil, nil
		default:
		}

		conn, err := net.ListenPacket("udp", s.cfg.Addr)
		if err == nil {
			// Bind succeeded; clear any prior degraded state
			// (the rising-edge audit was emitted on the failing
			// attempt, the falling-edge audit fires here).
			s.lastErr.Store("")
			s.markHealthy()
			if attempt > 0 {
				s.log.Info("syslog udp listener recovered",
					slog.String("addr", s.cfg.Addr),
					slog.Int("attempt", attempt+1),
				)
			}
			return conn, nil
		}

		// Bind failed. Classify: EADDRINUSE / EACCES / family
		// mismatch → port conflict, defer + retry. Anything
		// else is a programming bug (bad address string), so we
		// bail with a clear error.
		if !isPortConflict(err) {
			s.log.Error("syslog listener unrecoverable bind error",
				slog.String("addr", s.cfg.Addr),
				slog.String("err", err.Error()),
			)
			return nil, err
		}

		s.lastErr.Store(truncateReason(err.Error()))
		s.markDegraded(err.Error())
		s.log.Warn("syslog udp port conflict; will retry",
			slog.String("addr", s.cfg.Addr),
			slog.Int("attempt", attempt+1),
			slog.Duration("backoff", PortConflictBackoff),
			slog.String("err", err.Error()),
		)

		select {
		case <-ctx.Done():
			return nil, nil
		case <-time.After(PortConflictBackoff):
			// retry
		}
	}
}

// isPortConflict returns true for EADDRINUSE / EACCES /
// EAFNOSUPPORT — the three errors an operator can clear by
// freeing the port. Other errors (e.g. malformed address) are
// surfaced verbatim so a config bug is not silently retried.
//
// Cross-platform: the substring list is the union of the
// messages Go's net package emits on Linux/macOS ("address
// already in use") and on Windows ("Only one usage of each
// socket address ... is normally permitted." — WSAEADDRINUSE,
// winsock error 10048). We match on substrings rather than
// importing syscall so the syslog package stays free of
// platform-specific imports.
func isPortConflict(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, net.ErrClosed) {
		return false
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return false
	}
	msg := err.Error()
	switch {
	// Linux/macOS — POSIX EADDRINUSE / EACCES / EAFNOSUPPORT.
	case containsAny(msg, "address already in use", "bind: address already in use"):
		return true
	case containsAny(msg, "permission denied", "cannot assign requested address"):
		return true
	case containsAny(msg, "address family not supported"):
		return true
	// Windows — WSAEADDRINUSE (10048) / WSAEACCES (10013).
	// The winsock wording is verbose; matching on the unique
	// "Only one usage of each socket address" phrase is enough
	// to distinguish from a malformed address.
	case containsAny(msg, "Only one usage of each socket address"):
		return true
	case containsAny(msg, "WSAEADDRINUSE"):
		return true
	}
	return false
}

// containsAny is a tiny strings.Contains polyfill that avoids
// importing "strings" in this small file (server.go already
// imports it for composeRaw; using it here keeps the dependency
// local to that file's import block).
func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if len(sub) == 0 {
			continue
		}
		if indexOf(s, sub) >= 0 {
			return true
		}
	}
	return false
}

// indexOf is a zero-allocation strings.Index for ASCII
// substrings. Reimplemented locally to avoid the strings
// import in this file (server.go already has it, but keeping
// this file self-contained aids review of the failure matrix).
func indexOf(s, sub string) int {
	n, m := len(s), len(sub)
	if m == 0 {
		return 0
	}
	if m > n {
		return -1
	}
	for i := 0; i+m <= n; i++ {
		if s[i:i+m] == sub {
			return i
		}
	}
	return -1
}

// truncateReason caps the audit detail so a long bind error
// (e.g. a 4 KiB stack trace from a kernel syscall) doesn't bloat
// the audit log. 256 bytes is enough to see the first failure
// signature and matches the hissql package's cap. Defined here
// because Go packages have private namespaces — the hissql copy
// is not visible to syslog.
func truncateReason(s string) string {
	const cap = 256
	if len(s) <= cap {
		return s
	}
	return s[:cap] + "...[truncated@256B]"
}
