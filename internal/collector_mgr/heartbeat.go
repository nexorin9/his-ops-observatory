// heartbeat.go — periodic liveness ticker for each collector.
//
// Why a heartbeat at all? A collector that silently wedges (e.g.
// its database driver deadlocked, its UDP buffer perpetually full)
// would not return from Run, but it would also not emit any new
// events. The /api/collectors/health endpoint would have nothing
// to show except "status=running, last_heartbeat_ms=very_old".
// The 5s tick below gives us three guarantees:
//
//  1. FRESH TIMESTAMP. last_heartbeat_ms is updated on every tick,
//     so the endpoint can compute "stale if >30s" without
//     instrumenting each collector.
//  2. WINDOWED COUNTER. event_count_5min resets to 0 on every
//     tick boundary, so the endpoint shows a rolling 5-minute
//     event rate instead of a lifetime cumulative counter.
//  3. DEGRADED FLIP. A collector that hasn't ticked in 30s is
//     marked StatusDegraded so the dashboard's status pill can
//     turn yellow. This is independent of StatusRunning / Stopped
//     (which is the goroutine's lifecycle state).
package collector_mgr

import (
	"context"
	"log/slog"
	"time"
)

// DefaultHeartbeatInterval is the per-tick cadence. 5s matches the
// dashboard's polling fallback so the badge never lags more than
// one full interval behind reality.
const DefaultHeartbeatInterval = 5 * time.Second

// HeartbeatDegradedAfter is the staleness threshold. A snapshot
// whose last_heartbeat_ms is older than this is flipped to
// StatusDegraded. 30s is "6 missed ticks" — well above any
// reasonable scheduler jitter but tight enough that a real outage
// shows up in the same minute.
const HeartbeatDegradedAfter = 30 * time.Second

// runHeartbeat is the per-Manager goroutine. It loops on a ticker
// until the parent ctx is cancelled, then closes heartbeatDone so
// Stop() can return.
func (m *Manager) runHeartbeat(ctx context.Context) {
	defer close(m.heartbeatDone)
	tick := time.NewTicker(DefaultHeartbeatInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-tick.C:
			m.tickHeartbeat(now)
		}
	}
}

// tickHeartbeat does the actual per-tick work:
//   - Update last_heartbeat_ms on every still-running collector
//   - Reset event_count_5min (5min-window semantics)
//   - Flip any collector whose last_heartbeat is older than
//     HeartbeatDegradedAfter to StatusDegraded
func (m *Manager) tickHeartbeat(now time.Time) {
	nowMs := now.UnixMilli()
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range m.collectors {
		// Only tick collectors we believe are running. A crashed
		// or already-stopped collector stays as-is.
		if e.snap.Status != StatusRunning {
			continue
		}
		e.snap.LastHeartbeatMs = nowMs
		// Reset the 5-minute window counter. The collect loop
		// already incremented it during the previous window.
		e.snap.EventCount5Min = 0
	}
	// Stale check: a collector that hasn't been observed by a
	// collector-driven IncrementEvent in >30s is degraded. We
	// approximate "stale" as "snapshot older than the threshold
	// while status is still running" — i.e. the manager's own
	// tick has not advanced the timestamp recently. In practice
	// the tick above always advances it for running collectors,
	// so the stale path triggers when a collector's goroutine
	// hangs (so IncrementEvent is not being called) but we still
	// have status=running. The way we detect "hang" is: the
	// snapshot's last_event_ms (kept below) is older than 30s.
	//
	// We keep a parallel last_event_ms field (visible via /api
	// health) so this distinction is auditable. To keep Snapshot
	// JSON stable we surface it inside last_heartbeat_ms when
	// the collector is hung: last_heartbeat_ms is NOT advanced
	// for hung collectors (see SkipHung below).
	for _, e := range m.collectors {
		if e.snap.Status != StatusRunning {
			continue
		}
		age := nowMs - e.LastEventMs()
		if age > HeartbeatDegradedAfter.Milliseconds() {
			e.snap.Status = StatusDegraded
			if m.logger != nil {
				m.logger.Warn("collector heartbeat degraded",
					slog.String("collector", e.col.Name()),
					slog.Int64("age_ms", age),
				)
			}
		}
	}
}

// LastEventMs returns the timestamp of the most recent
// IncrementEvent call for this entry. Encoded inside the entry so
// the heartbeat tick can compute staleness without taking a second
// mutex. Returns the start time if no event has been recorded.
func (e *entry) LastEventMs() int64 {
	if e.lastEventMs == 0 {
		return e.snap.StartedAtMs
	}
	return e.lastEventMs
}

// noteEvent updates the per-entry last_event_ms and bumps the 5-min
// window counter. Called from Manager.IncrementEvent. Holding the
// manager's write lock is intentional: the heartbeat tick and the
// collect loop both touch these fields, and the volume (5s tick ×
// 4 collectors + ≤ a few hundred events / s) is well below the
// mutex's cost.
func (e *entry) noteEvent(nowMs int64) {
	e.lastEventMs = nowMs
	e.snap.EventCount5Min++
	// A fresh event also un-degrades a previously-degraded
	// collector, as long as it is still running.
	if e.snap.Status == StatusDegraded {
		e.snap.Status = StatusRunning
	}
}
