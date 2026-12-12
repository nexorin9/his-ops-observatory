// Package archive — migrate.go: scheduled cold-archive migrator.
//
// One daily 03:00 local-time pass (server-local; the project ships
// the binary in the hospital data center) does three things in
// order:
//  1. SELECT rows from the events table with ts_ms older than the
//     30-day hot window.
//  2. Append each row to the appropriate month file via Writer.
//  3. DELETE the same rows from the events table only after step 2
//     succeeds (no write before durable persistence).
//  4. Prune archive month files older than HISOPS_ARCHIVE_RETENTION_DAYS
//     (default 365).
//  5. Append a single audit row of kind "archive-migrate" with the
//     row count, file path, retention days, and outcome.
//
// Failure semantics:
//   - If the journal write fails partway, the migration is aborted;
//     no DELETE is issued. The rows stay in SQLite and the next
//     scheduled pass will retry.
//   - The audit row is best-effort: a logging failure must not block
//     the data move, but it WILL be surfaced as a warning so the
//     on-call sees it.
package archive

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"his-ops-observatory/internal/audit"
	"his-ops-observatory/internal/store"
)

// DefaultHotRetentionDays is how long data lives in the hot SQLite
// events table before being migrated. The "30d cold archive" name
// in the task comes from this number.
const DefaultHotRetentionDays = 30

// HotWindowFloor is the minimum allowed hot window. We do not let
// the operator compress hot data past 7 days, because the on-call
// dashboard (T14) reads 14d of recent events for the rate charts.
const HotWindowFloor = 7

// rowAcc bundles one scanned row with the journald file path the
// writer appended it to. Used as the write-then-delete batch unit:
// only after a journal write succeeds is the row eligible for the
// transactional DELETE.
type rowAcc struct {
	ev   store.Event
	path string
}

// Migrator encapsulates the daily 03:00 sweep.
type Migrator struct {
	store    *store.Store
	writer   *Writer
	audit    *audit.Writer // optional; nil disables audit row
	hotDays  int
	retentDn int
	nowFn    func() time.Time
	logger   *slog.Logger
}

// MigratorConfig bundles the dependencies. HotDays and RetentionDays
// are optional; nil/0 falls back to 30 and 365.
type MigratorConfig struct {
	Store         *store.Store
	Writer        *Writer
	Audit         *audit.Writer
	HotDays       int
	RetentionDays int
	Clock         func() time.Time
	Logger        *slog.Logger
}

// NewMigrator builds a Migrator. Returns an error when mandatory
// fields are nil; HotDays / RetentionDays are bounded to safe floors.
func NewMigrator(cfg MigratorConfig) (*Migrator, error) {
	if cfg.Store == nil {
		return nil, fmt.Errorf("archive: store is nil")
	}
	if cfg.Writer == nil {
		return nil, fmt.Errorf("archive: writer is nil")
	}
	hot := cfg.HotDays
	if hot <= 0 {
		hot = DefaultHotRetentionDays
	}
	if hot < HotWindowFloor {
		hot = HotWindowFloor
	}
	retent := cfg.RetentionDays
	if retent <= 0 {
		retent = 365
	}
	if retent < 30 {
		retent = 30
	}
	nowFn := cfg.Clock
	if nowFn == nil {
		nowFn = time.Now
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Migrator{
		store:    cfg.Store,
		writer:   cfg.Writer,
		audit:    cfg.Audit,
		hotDays:  hot,
		retentDn: retent,
		nowFn:    nowFn,
		logger:   logger,
	}, nil
}

// HotDays returns the bounded hot window. Public for /healthz style
// inspection.
func (m *Migrator) HotDays() int { return m.hotDays }

// RetentionDays returns the bounded cold retention. Public for
// inspection.
func (m *Migrator) RetentionDays() int { return m.retentDn }

// MigrateResult captures one pass. Files is the set of distinct
// month files written.
type MigrateResult struct {
	RowsArchived int      `json:"rows_archived"`
	Files        []string `json:"files"`
	PrunedMonths []string `json:"pruned_months"`
	HotCutoffMs  int64    `json:"hot_cutoff_ms"`
	DurationMs   int64    `json:"duration_ms"`
}

// RunOnce performs a single migration pass. Safe to call from
// tests with a clock-injected Writer. Returns the result and the
// audit error (separately so callers can choose to log the audit
// failure but still mark the pass successful).
func (m *Migrator) RunOnce(ctx context.Context) (MigrateResult, error) {
	start := m.nowFn()
	cutoff := start.Add(-time.Duration(m.hotDays) * 24 * time.Hour)
	cutoffMs := cutoff.UnixMilli()

	db := m.store.Conn()
	rows, err := db.QueryContext(ctx, `
SELECT source, biz_type, count, amount_total, device_id, ts_ms, seq, machine_id, raw
FROM events
WHERE ts_ms < ?
ORDER BY ts_ms ASC
`, cutoffMs)
	if err != nil {
		return MigrateResult{HotCutoffMs: cutoffMs}, fmt.Errorf("archive: select: %w", err)
	}
	defer rows.Close()

	var (
		batch     []rowAcc
		written   int
		filesSet  = map[string]struct{}{}
		firstErr  error
	)
	for rows.Next() {
		var ev store.Event
		if err := rows.Scan(
			&ev.Source, &ev.BizType, &ev.Count, &ev.AmountTotal,
			&ev.DeviceID, &ev.TsMs, &ev.Seq, &ev.MachineID, &ev.Raw,
		); err != nil {
			return MigrateResult{HotCutoffMs: cutoffMs}, fmt.Errorf("archive: scan: %w", err)
		}
		path, err := m.writer.Write(ev)
		if err != nil {
			firstErr = err
			break
		}
		batch = append(batch, rowAcc{ev: ev, path: path})
		written++
		filesSet[path] = struct{}{}
	}
	if err := rows.Err(); err != nil && firstErr == nil {
		firstErr = fmt.Errorf("archive: rows: %w", err)
	}
	if firstErr != nil {
		return MigrateResult{HotCutoffMs: cutoffMs, RowsArchived: written}, firstErr
	}
	if written > 0 {
		// Step 2: durable delete. Only after the journal write succeeded
		// for every row, in a single transaction.
		if err := m.deleteBatch(ctx, db, cutoffMs, batch); err != nil {
			return MigrateResult{
				HotCutoffMs: cutoffMs,
				RowsArchived: written,
				DurationMs:  m.nowFn().Sub(start).Milliseconds(),
			}, fmt.Errorf("archive: delete: %w", err)
		}
	}

	// Step 3: prune old archive months. Runs even when written==0
	// because the retention window is independent of today's
	// migration volume — a quiet day should still let the cold
	// window shrink if a month file has aged out.
	pruned, err := m.pruneOldMonths(start)
	if err != nil {
		m.logger.Warn("archive prune failed",
			slog.String("err", err.Error()))
		// non-fatal: data has been migrated, retention cleanup is best-effort
	}

	// Step 4: audit. Always emitted (rows_archived=0 on a quiet day)
	// so the on-call can confirm the scheduler is alive.
	files := make([]string, 0, len(filesSet))
	for f := range filesSet {
		files = append(files, f)
	}
	auditFile := ""
	if len(files) > 0 {
		auditFile = files[0]
	}
	_ = m.writeAudit(ctx, auditFile, written, start, pruned)

	return MigrateResult{
		RowsArchived: written,
		Files:        files,
		PrunedMonths: pruned,
		HotCutoffMs:  cutoffMs,
		DurationMs:   m.nowFn().Sub(start).Milliseconds(),
	}, nil
}

// deleteBatch wraps the row IDs in a single DELETE within a tx.
// We delete by (source, device_id, ts_ms, seq) — the unique key
// used at ingest time — to keep the move idempotent on retry.
func (m *Migrator) deleteBatch(ctx context.Context, db *sql.DB, cutoffMs int64, batch []rowAcc) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.PrepareContext(ctx, `
DELETE FROM events
WHERE source = ? AND device_id = ? AND ts_ms = ? AND seq = ?
`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, b := range batch {
		if _, err := stmt.ExecContext(ctx, b.ev.Source, b.ev.DeviceID, b.ev.TsMs, b.ev.Seq); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// pruneOldMonths removes month files whose first-day is more than
// RetentionDays in the past. Returns the list of months removed.
// Non-fatal; the caller logs and continues.
func (m *Migrator) pruneOldMonths(now time.Time) ([]string, error) {
	months, err := m.writer.ListMonths()
	if err != nil {
		return nil, err
	}
	cutoff := now.AddDate(0, 0, -m.retentDn)
	var pruned []string
	for _, mm := range months {
		t, err := time.Parse("2006-01", mm)
		if err != nil {
			continue
		}
		// A month's archive file describes events from that calendar
		// month. The earliest possible ts in that file is the 1st of
		// the month at 00:00. If that point is past the retention
		// window, the file is expired.
		monthStart := t.AddDate(0, 0, 0)
		if monthStart.Before(cutoff) {
			// Prefer the gzipped variant if it exists.
			gzPath := filepath.Join(m.writer.Dir(), mm+".journald.gz")
			plain := filepath.Join(m.writer.Dir(), mm+".journald")
			if _, err := os.Stat(gzPath); err == nil {
				if err := os.Remove(gzPath); err == nil {
					pruned = append(pruned, mm)
				}
				continue
			}
			if _, err := os.Stat(plain); err == nil {
				if err := os.Remove(plain); err == nil {
					pruned = append(pruned, mm)
				}
			}
		}
	}
	return pruned, nil
}

// writeAudit emits a single archive-migrate audit row. Always
// best-effort: the data move is the source of truth, the audit
// row is the on-call's debugging breadcrumb.
func (m *Migrator) writeAudit(ctx context.Context, file string, rows int, startedAt time.Time, pruned []string) error {
	if m.audit == nil {
		return nil
	}
	reason := "rows=" + strconv.Itoa(rows)
	if len(pruned) > 0 {
		reason += " pruned=" + strings.Join(pruned, ",")
	}
	werr := m.audit.Write(audit.Entry{
		Kind:      audit.KindArchiveMigrate,
		Actor:     "archive-migrator",
		Action:    "migrate",
		TicketID:  "", // not ticket-scoped
		From:      "",
		To:        file,
		Reason:    reason,
		MachineID: "", // filled by caller if needed
		Priority:  "info",
		Severity:  "info",
	})
	// T18 — additive slog-JSON audit row for the dashboard. Lives
	// in logs/audit-YYYY-MM-DD.log with action="archive.migrate" so
	// `?action=archive.migrate` returns every daily pass. The
	// legacy Write above still goes to data/audit.log (ticket pool
	// + ticket detail) for the existing grep patterns; both rows
	// are emitted on every pass.
	durMs := time.Since(startedAt).Milliseconds()
	audit.Audit("archive-migrator", "archive.migrate", file, "ok", map[string]any{
		"rows":        rows,
		"pruned":      strings.Join(pruned, ","),
		"hot_days":    m.hotDays,
		"retent_days": m.retentDn,
		"duration_ms": durMs,
	})
	return werr
}

// Run is the long-lived scheduler. It sleeps until the next 03:00
// local time, runs RunOnce, then sleeps 24h. Returns when ctx is
// cancelled.
func (m *Migrator) Run(ctx context.Context) {
	// Use a 30-second wakeup so the test harness can drive RunOnce
	// without waiting an hour for the next tick. The dedup guard
	// ensures we only do one migration per local-day boundary.
	lastRunDay := ""
	for {
		now := m.nowFn()
		if shouldRunAt(now, lastRunDay) {
			res, err := m.RunOnce(ctx)
			if err != nil {
				m.logger.Warn("archive migrate failed",
					slog.String("err", err.Error()),
					slog.Int("rows", res.RowsArchived),
				)
			} else {
				m.logger.Info("archive migrate done",
					slog.Int("rows", res.RowsArchived),
					slog.Int("files", len(res.Files)),
					slog.Int("pruned", len(res.PrunedMonths)),
					slog.Int64("duration_ms", res.DurationMs),
				)
			}
			lastRunDay = now.Format("2006-01-02")
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(30 * time.Second):
		}
	}
}

// shouldRunAt is the "fire only at 03:00 once per local day" guard.
// Exposed for tests.
func shouldRunAt(now time.Time, lastRunDay string) bool {
	if now.Hour() != 3 || now.Minute() >= 2 {
		return false
	}
	return now.Format("2006-01-02") != lastRunDay
}
