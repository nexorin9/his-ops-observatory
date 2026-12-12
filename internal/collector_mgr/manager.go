// Package collector_mgr owns the lifecycle of the four long-running
// collector goroutines (hissql / syslog / snmp / webhook).
//
// Why a manager instead of raw goroutines in main.go:
//
//  1. CRASH ISOLATION. A panic in any one collector must not tear
//     down the whole process. Each Run is wrapped in defer-recover;
//     a recovered panic writes an audit row ("collector-panic") and
//     the manager keeps the other 3 collectors running.
//  2. UNIFORM SHUTDOWN. SIGINT / SIGTERM from systemd / docker stop
//     must drain in-flight events (≤30s), then close the store, then
//     close the HTTP server (≤10s grace) — in that order. The
//     manager exposes a single Stop() that drives that sequence.
//  3. OBSERVABILITY. /api/collectors/health returns a snapshot of
//     every collector: name, status (running/stopped/degraded),
//     last_heartbeat, event_count_5min. The heartbeat ticker
//     (heartbeat.go) updates those fields in memory every 5s.
//
// The manager does NOT own the collect/store/http dependencies; the
// caller wires them in at construction time. The manager only owns
// the goroutine lifetime + heartbeat + crash isolation.
package collector_mgr

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"his-ops-observatory/internal/audit"
)

// Status is the on-the-wire state of a single collector. Kept tiny
// so /api/collectors/health stays under a few hundred bytes even
// with 4 collectors.
type Status string

const (
	StatusRunning  Status = "running"
	StatusStopped  Status = "stopped"
	StatusDegraded Status = "degraded"
	StatusCrashed  Status = "crashed"
)

// Snapshot is one row in /api/collectors/health. Fields are
// populated by heartbeat.go on the 5s tick and by Manager.Start
// when the goroutine actually begins.
type Snapshot struct {
	Name            string    `json:"name"`
	Status          Status    `json:"status"`
	LastHeartbeatMs int64     `json:"last_heartbeat_ms"`
	EventCount5Min  int64     `json:"event_count_5min"`
	StartedAtMs     int64     `json:"started_at_ms"`
	LastError       string    `json:"last_error,omitempty"`
	RestartCount    int       `json:"restart_count"`
}

// Collector is the minimal contract every collector must satisfy.
// All four of hissql / syslog / snmp / webhook already have a
// `Run(ctx context.Context) error` method, so the wrapper is
// mechanical.
type Collector interface {
	Name() string
	Run(ctx context.Context) error
}

// CollectorFunc lets callers wrap a plain function as a Collector
// without having to define a struct. Used by tests for the
// panic-collector mock and by main.go for the alert-queue / detect
// goroutines that are not part of the 4-stream contract but still
// share the same lifecycle.
type CollectorFunc struct {
	N  string
	Fn func(ctx context.Context) error
}

func (c *CollectorFunc) Name() string                  { return c.N }
func (c *CollectorFunc) Run(ctx context.Context) error { return c.Fn(ctx) }

// Manager owns the 4 collector goroutines. Construct via New, then
// Register collectors one by one (or via RegisterAll), then call
// Start(ctx). The same ctx should be the long-running context of
// the process; Stop() uses a derived ctx with the 30s drain budget.
type Manager struct {
	mu        sync.RWMutex
	collectors []*entry
	logger    *slog.Logger
	auditW    *audit.Writer

	heartbeatCancel context.CancelFunc
	heartbeatDone   chan struct{}
	running         bool
}

// entry is the manager's internal bookkeeping for one collector.
// Public consumers see only the Snapshot view; the wg / cancel /
// start time / last-event timestamp live here.
//
// recentEvents / recentErrors are ring buffers (cap 20 / 5)
// consulted by /api/collectors/:name so an operator can see the
// most recent activity for a single collector without grepping
// logs. They are NOT persisted; they reset on process restart.
type entry struct {
	col         Collector
	cancel      context.CancelFunc
	snap        Snapshot
	wg          sync.WaitGroup
	lastEventMs int64 // unix-ms of the most recent IncrementEvent

	recentEvents []EventRecord
	recentErrors []ErrorRecord
}

// New builds a Manager. logger and auditW may be nil; in that case
// the manager runs in quiet mode (no panic-audit, no log lines).
// In production main.go wires both; tests may pass nil for either.
func New(logger *slog.Logger, auditW *audit.Writer) *Manager {
	return &Manager{
		logger: logger,
		auditW: auditW,
	}
}

// Register adds a collector to the manager. The collector's goroutine
// does NOT start until Start is called. Register after Start is a
// programming error and returns an error rather than silently
// appending to a running manager.
func (m *Manager) Register(c Collector) error {
	if c == nil {
		return errors.New("collector_mgr: nil collector")
	}
	if c.Name() == "" {
		return errors.New("collector_mgr: collector has empty name")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.running {
		return fmt.Errorf("collector_mgr: cannot register %q after Start", c.Name())
	}
	for _, e := range m.collectors {
		if e.col.Name() == c.Name() {
			return fmt.Errorf("collector_mgr: duplicate collector name %q", c.Name())
		}
	}
	m.collectors = append(m.collectors, &entry{
		col:  c,
		snap: Snapshot{Name: c.Name(), Status: StatusStopped},
	})
	return nil
}

// RegisterAll is sugar for Register(c) over a slice. Stops at the
// first error and returns it so callers can fail-fast at boot.
func (m *Manager) RegisterAll(cs []Collector) error {
	for _, c := range cs {
		if err := m.Register(c); err != nil {
			return err
		}
	}
	return nil
}

// Start launches one goroutine per registered collector, each wrapped
// in a per-collector context (cancelled on Stop) and a panic-recover
// middleware that writes an audit row. After all goroutines are
// launched the heartbeat ticker begins.
//
// The returned ctx is the manager's internal "in-flight" context;
// callers normally do NOT need it but it is exposed so test code
// can race Stop against a deterministic deadline.
func (m *Manager) Start(parent context.Context) (context.Context, error) {
	m.mu.Lock()
	if m.running {
		m.mu.Unlock()
		return nil, errors.New("collector_mgr: Start called twice")
	}
	if len(m.collectors) == 0 {
		m.mu.Unlock()
		return nil, errors.New("collector_mgr: no collectors registered")
	}
	m.running = true
	m.mu.Unlock()

	ctx, cancel := context.WithCancel(parent)
	m.heartbeatCancel = func() { cancel() } // cancel is also used to stop the heartbeats
	// heartbeatDone is closed when the heartbeat goroutine returns.
	m.heartbeatDone = make(chan struct{})

	m.mu.Lock()
	for _, e := range m.collectors {
		e.start(ctx, m.auditW, m.logger)
	}
	m.mu.Unlock()

	go m.runHeartbeat(ctx)
	return ctx, nil
}

// start (lowercase) is the per-entry goroutine launcher. Public
// only via Manager.Start. The defer-recover here is the actual
// crash-isolation boundary; everything above is bookkeeping.
func (e *entry) start(parent context.Context, auditW *audit.Writer, logger *slog.Logger) {
	ctx, cancel := context.WithCancel(parent)
	e.cancel = cancel
	e.snap.StartedAtMs = time.Now().UnixMilli()
	e.snap.LastHeartbeatMs = e.snap.StartedAtMs
	e.snap.Status = StatusRunning
	// T18 — additive slog-JSON audit row for the dashboard. Emitted
	// at the moment the manager hands the collector a goroutine so
	// `?action=collector.start` returns every boot-time row with
	// the started_at_ms and the per-collector attempt index. The
	// legacy audit path is unused here (no AuditWriter row written
	// for the normal start) — only the new pipeline carries it.
	audit.Audit("collector-mgr", "collector.start", e.col.Name(), "ok", map[string]any{
		"started_at_ms": e.snap.StartedAtMs,
	})
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		defer func() {
			if r := recover(); r != nil {
				// A panic in the collector must NOT take down the
				// process. Write an audit row (if writer is wired),
				// log a structured error (if logger is wired), mark
				// the snapshot as crashed, and return. The other
				// collectors' goroutines are unaffected.
				stack := string(debug.Stack())
				if auditW != nil {
					_ = auditW.Write(audit.Entry{
						Kind:   "collector-panic",
						Actor:  "collector-mgr",
						Action: "recover",
						From:   e.col.Name(),
						To:     "crashed",
						Reason: fmt.Sprintf("panic: %v", r),
					})
				}
				// T18 — additive slog-JSON audit row for the dashboard.
				// Lives in logs/audit-YYYY-MM-DD.log with
				// action="collector.panic" so a `?action=collector.panic`
				// query returns every recovered panic in the order
				// they happened. The legacy Write above still goes
				// to data/audit.log for the existing grep patterns.
				audit.Audit("collector-mgr", "collector.panic", e.col.Name(), "fail", map[string]any{
					"panic": fmt.Sprintf("%v", r),
					"stack": stack,
				})
				if logger != nil {
					logger.Error("collector panic recovered",
						slog.String("collector", e.col.Name()),
						slog.Any("panic", r),
						slog.String("stack", stack),
					)
				}
				e.snap.Status = StatusCrashed
				e.snap.LastError = fmt.Sprintf("panic: %v", r)
				// T31 — also push the panic into the per-collector
				// ring buffer so /api/collectors/<name> shows it under
				// recent_errors. We use the entry's own appendError
				// (rather than Manager.RecordError) to keep the recover
				// handler free of any locking that RecordError would
				// have to take. The buffer cap is the same (5).
				e.appendError(ErrorRecord{
					TsMs: time.Now().UnixMilli(),
					Err:  e.snap.LastError,
				})
			}
		}()
		if err := e.col.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			if logger != nil {
				logger.Warn("collector exited with error",
					slog.String("collector", e.col.Name()),
					slog.String("err", err.Error()),
				)
			}
			// T18 — additive slog-JSON audit row for the dashboard.
			// Distinct action ("collector.degraded") from the clean
			// exit below so the dashboard can split "degraded"
			// (the collector returned an error and stopped) from
			// "stopped" (ctx-cancelled clean shutdown). The
			// snapshot still flips to StatusStopped here for
			// backwards compat with /api/collectors/health; the
			// "degraded" label lives only in the audit pipeline.
			audit.Audit("collector-mgr", "collector.degraded", e.col.Name(), "degraded", map[string]any{
				"err": err.Error(),
			})
			e.snap.Status = StatusStopped
			e.snap.LastError = err.Error()
		} else {
			// Clean shutdown (context cancelled) — only flip status
			// if we were not already crashed.
			if e.snap.Status != StatusCrashed {
				// T18 — additive slog-JSON audit row for the dashboard.
				// Clean ctx-cancelled exit; same `actor=collector-mgr`
				// family as the start/panic/degraded rows so a
				// single `?actor=collector-mgr` query returns the
				// full lifecycle of one collector.
				audit.Audit("collector-mgr", "collector.stopped", e.col.Name(), "ok", nil)
				e.snap.Status = StatusStopped
			}
		}
	}()
}

// Stop performs the graceful shutdown sequence:
//  1. Cancel each per-collector context (drains in-flight).
//  2. Wait for all collector goroutines, up to drainTimeout (30s).
//  3. Stop the heartbeat goroutine.
//  4. Return once everything is quiet OR the deadline expires.
//
// The HTTP server is NOT owned by the manager; main.go is
// responsible for calling srv.Shutdown(httpCtx) AFTER Stop returns.
// The store is similarly external — main.go defers st.Close() to
// run last. The contract is: Stop unblocks pending writes from
// collectors so the store can be closed without losing data.
func (m *Manager) Stop(drainTimeout time.Duration) error {
	m.mu.RLock()
	entries := append([]*entry(nil), m.collectors...)
	m.mu.RUnlock()

	// 1. Cancel every per-collector context. The cancel func was
	// captured at start; calling it tells Run() to return at the
	// next ctx.Done() check.
	for _, e := range entries {
		e.cancel()
	}

	// 2. Wait with a deadline. After the deadline, log a warning
	// and let the process exit anyway — a stuck collector must
	// not block restart loops.
	deadline := time.Now().Add(drainTimeout)
	doneCh := make(chan struct{})
	go func() {
		for _, e := range entries {
			e.wg.Wait()
		}
		close(doneCh)
	}()
	var timedOut bool
	select {
	case <-doneCh:
		// Clean drain
	case <-time.After(time.Until(deadline)):
		timedOut = true
		if m.logger != nil {
			m.logger.Warn("collector drain exceeded timeout",
				slog.Duration("drain_timeout", drainTimeout),
			)
		}
	}

	// 3. Stop the heartbeat ticker.
	if m.heartbeatCancel != nil {
		m.heartbeatCancel()
	}
	if m.heartbeatDone != nil {
		select {
		case <-m.heartbeatDone:
		case <-time.After(2 * time.Second):
			// Heartbeat goroutine is best-effort; 2s is plenty.
		}
	}

	m.mu.Lock()
	m.running = false
	m.mu.Unlock()

	if timedOut {
		return fmt.Errorf("collector_mgr: drain timeout after %s", drainTimeout)
	}
	return nil
}

// Snapshots returns a copy of every collector's current snapshot.
// /api/collectors/health calls this once per request. Returning a
// copy (not the live slice) means the HTTP handler can JSON-encode
// without racing the heartbeat writer.
func (m *Manager) Snapshots() []Snapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]Snapshot, 0, len(m.collectors))
	for _, e := range m.collectors {
		out = append(out, e.snap)
	}
	return out
}

// IncrementEvent bumps event_count_5min for a given collector. The
// collect loop calls this after every successful event insert; the
// heartbeat ticker is responsible for the 5-minute window reset
// (it zeroed the counter at the start of the tick; new events
// accumulated during the tick are kept until the next tick).
func (m *Manager) IncrementEvent(name string) {
	nowMs := time.Now().UnixMilli()
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range m.collectors {
		if e.col.Name() == name {
			e.noteEvent(nowMs)
			return
		}
	}
}

// Names returns the registered collector names in registration
// order. Convenience for /readyz and other diagnostics.
func (m *Manager) Names() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, 0, len(m.collectors))
	for _, e := range m.collectors {
		out = append(out, e.col.Name())
	}
	return out
}
