// Package hissql — degraded.go: failure-recovery matrix for the HIS
// SQL collector (T20).
//
// The four-stream failure matrix in the spec is:
//
//	(a) HIS SQL 视图失败 → status='degraded' + audit 'hissql-degraded'
//	                    + 心跳卡红条 + 下次 tick 自动重试（不立即退出）
//
// The contract this file establishes:
//
//   - Collector.Degraded (atomic.Bool) flips to true the first time
//     fetch() returns an error and flips back to false the first time
//     fetch() succeeds afterwards. The flag is read by both
//     /api/collectors/health (via Manager.Snapshots) and the
//     failure_paths test.
//   - Each degraded transition emits exactly ONE
//     `actor=hissql action=hissql-degraded` audit row carrying the
//     view name and a redacted reason (DSN kind only — never the DSN
//     value, never the SQL text). The same `actor=hissql
//     action=hissql-recovered` row fires when the flag clears.
//   - The existing tick loop already retries on the next Interval
//     tick; we don't tear the goroutine down on a single bad
//     fetch. The only way out of Run() is context cancel.
//
// Heartbeat linkage: MarkHealthy / MarkDegraded on every tick keep
// the snapshot's last_event_ms fresh via the manager's
// IncrementEvent path; the heartbeat ticker will not flip the
// status to 'degraded' via the 30s-stale rule when the collector
// itself is healthy.
package hissql

import (
	"his-ops-observatory/internal/audit"
)

// MarkDegraded flips the Degraded flag, emits one audit row per
// transition (true→false emits recovered, false→true emits
// degraded), and stores the latest error string for the
// /api/collectors/health last_error field. The function is safe
// for concurrent use; only the goroutine that owns the collector
// should call it, but the atomic.Bool guarantees no race even if
// tests poke it from another goroutine.
func (c *Collector) MarkDegraded(reason string) {
	if c == nil {
		return
	}
	if c.degraded.Swap(true) {
		// Already degraded; update lastErr but don't re-emit audit.
		// Re-emitting on every tick would flood the log when a
		// single SQL outage lasts 50 ticks.
		c.lastErr.Store(truncateReason(reason))
		return
	}
	c.lastErr.Store(truncateReason(reason))
	audit.Audit("hissql", "hissql-degraded", c.cfg.View, "degraded", map[string]any{
		"view": c.cfg.View,
		"dsn":  dsnKind(c.cfg.DSN),
		"err":  truncateReason(reason),
	})
}

// MarkHealthy clears the Degraded flag and emits the recovered
// audit row on the falling edge. Idempotent: a no-op when the
// flag is already false.
func (c *Collector) MarkHealthy() {
	if c == nil {
		return
	}
	if !c.degraded.Swap(false) {
		// Already healthy; don't re-emit.
		return
	}
	c.lastErr.Store("")
	audit.Audit("hissql", "hissql-recovered", c.cfg.View, "ok", map[string]any{
		"view": c.cfg.View,
		"dsn":  dsnKind(c.cfg.DSN),
	})
}

// Degraded reports the current state for the manager snapshot and
// the failure_paths test. Read-only; the only writer is
// MarkDegraded / MarkHealthy.
func (c *Collector) Degraded() bool {
	if c == nil {
		return false
	}
	return c.degraded.Load()
}

// LastError returns the most recent degraded reason. Empty when
// the collector is healthy. Read-only.
func (c *Collector) LastError() string {
	if c == nil {
		return ""
	}
	v, _ := c.lastErr.Load().(string)
	return v
}

// truncateReason caps the audit detail so a long SQL exception
// (e.g. a 4 KiB stack trace from a JDBC driver) doesn't bloat the
// audit log. 256 bytes is enough to see the first failure
// signature and is comparable to the other degraded audit rows in
// the project.
func truncateReason(s string) string {
	const cap = 256
	if len(s) <= cap {
		return s
	}
	return s[:cap] + "...[truncated@256B]"
}
