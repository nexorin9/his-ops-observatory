// graceful.go — process-level signal handling for the 4 collector
// goroutines + their dependencies (SQLite store + HTTP server).
//
// Why a separate file: the manager owns collector goroutine
// lifecycle; the store and the HTTP server are external
// dependencies. This file glues them together into a single
// shutdown sequence so main.go can write:
//
//	mgr, _ := collector_mgr.New(logger, auditW)
//	...
//	mgr.RunWithSignals(ctx, collector_mgr.ShutdownHooks{
//	    CloseStore:    func() error { return st.Close() },
//	    ShutdownHTTP:  func(ctx context.Context) error { return srv.Shutdown(ctx) },
//	})
//
// instead of duplicating signal/channel/timeout plumbing.
//
// Sequence on SIGTERM / SIGINT:
//
//  1. mgr.Stop(DrainTimeout)        — cancel ctx, wait up to 30s
//                                     for in-flight events
//  2. hooks.CloseStore()             — flush WAL, close SQLite
//  3. hooks.ShutdownHTTP(ctx)        — 10s grace, then cancel
//
// Order matters: closing the store before the HTTP server
// shutdown would let in-flight HTTP handlers that read from
// the store panic on a closed connection. Closing the store
// AFTER collectors have drained (so no more INSERTs) is safe.
// Closing the HTTP server LAST lets the /api/collectors/health
// endpoint keep responding throughout the drain.
package collector_mgr

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// DrainTimeout is the maximum time the manager waits for all
// collector goroutines to return after the in-flight context is
// cancelled. 30s covers one full retry cycle of the slowest
// stream (SNMP at 30s poll) plus a margin.
const DrainTimeout = 30 * time.Second

// HTTPShutdownTimeout is the grace period for the HTTP server
// after collectors have drained. 10s is the default for net/http
// graceful shutdown; long enough to flush SSE in-flight, short
// enough that a stuck connection does not hold up exit.
const HTTPShutdownTimeout = 10 * time.Second

// ShutdownHooks lets main.go wire the two external dependencies
// (store + HTTP server) into the shutdown sequence. Both fields
// are optional; if nil, the corresponding step is skipped (so the
// function still works in tests where only the manager is wired).
type ShutdownHooks struct {
	// CloseStore is called after collectors have drained. It
	// should flush any WAL and release the file lock.
	CloseStore func() error

	// ShutdownHTTP is called last with a context bounded by
	// HTTPShutdownTimeout. It should call srv.Shutdown(ctx) and
	// return whatever net/http returns.
	ShutdownHTTP func(ctx context.Context) error
}

// RunWithSignals blocks until either the parent context is
// cancelled OR one of SIGTERM / SIGINT is received. It then
// runs the full graceful-shutdown sequence described at the
// top of this file and returns. The caller is expected to
// exit (return from main) immediately after.
//
// The function returns nil on a clean drain, or the error
// from mgr.Stop if the drain timed out. Errors from
// CloseStore / ShutdownHTTP are logged but do NOT propagate
// — at that point the process is exiting anyway and a stuck
// SQLite close should not prevent the HTTP shutdown from
// being attempted.
func (m *Manager) RunWithSignals(parent context.Context, hooks ShutdownHooks) error {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(sigCh)

	// Block until either signal or parent cancel.
	select {
	case <-parent.Done():
		// Parent cancellation usually means main() decided to
		// shut down for a reason unrelated to a signal (e.g.
		// a fatal startup error from another goroutine). We
		// fall through to the same shutdown sequence.
		if m.logger != nil {
			m.logger.Info("parent context cancelled, beginning graceful shutdown")
		}
	case sig := <-sigCh:
		if m.logger != nil {
			m.logger.Info("signal received, beginning graceful shutdown",
				slog.String("signal", sig.String()),
			)
		}
	}

	// 1. Drain collector goroutines. mgr.Stop cancels every
	// per-collector context, then waits up to DrainTimeout
	// for the goroutines to return. After this returns, no
	// new writes can come from a collector.
	drainErr := m.Stop(DrainTimeout)

	// 2. Close the store. Safe now because no collector is
	// writing. If the store is already closed (e.g. main.go
	// owns the lifecycle and the same Close is called twice
	// in tests), the hook should be a no-op.
	if hooks.CloseStore != nil {
		if err := hooks.CloseStore(); err != nil {
			if m.logger != nil {
				m.logger.Warn("store close error during shutdown",
					slog.String("err", err.Error()),
				)
			}
		}
	}

	// 3. Shutdown HTTP. Uses a fresh context bounded by
	// HTTPShutdownTimeout so a stuck connection cannot wedge
	// the process past systemd's SIGKILL window.
	if hooks.ShutdownHTTP != nil {
		httpCtx, cancel := context.WithTimeout(context.Background(), HTTPShutdownTimeout)
		err := hooks.ShutdownHTTP(httpCtx)
		cancel()
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			if m.logger != nil {
				m.logger.Warn("http shutdown error",
					slog.String("err", err.Error()),
				)
			}
		}
	}

	if drainErr != nil {
		return drainErr
	}
	return nil
}
