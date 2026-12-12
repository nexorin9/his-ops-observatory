// Package store persists normalized events into a local SQLite database
// and provides read APIs for the query layer.
//
// Design contract (per plan.md §2 + spec.md §5):
//   - One table `events` with a composite UNIQUE key on
//     (source, device_id, ts_ms, seq) so duplicate ingest from collectors
//     is idempotent without a separate dedup pass.
//   - WAL journaling for concurrent reader/writer throughput.
//   - 30-day hot retention is the caller's responsibility (archive pkg).
//   - No PII columns. The schema enforces the count/amount_total contract
//     from spec.md §2; patients/visits never enter this table.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"his-ops-observatory/internal/audit"

	_ "modernc.org/sqlite" // pure-Go driver; no cgo
)

// Event is the canonical row written by every collector. Field names and
// types are part of the public contract — keep them stable; downstream
// readers (query, archive, alert) depend on the exact shape.
type Event struct {
	Source      string `json:"source"`       // his-sql | syslog | snmp | webhook | imap
	BizType     string `json:"biz_type"`     // register/pay/dispense/admit/heartbeat/...
	Count       int64  `json:"count"`        // aggregate counter; never a per-patient value
	AmountTotal int64  `json:"amount_total"` // aggregate fen; never a per-patient value
	DeviceID    string `json:"device_id"`    // empty for non-device events
	TsMs        int64  `json:"ts_ms"`        // unix ms (UTC)
	Seq         int64  `json:"seq"`          // monotonic per (source, device_id)
	MachineID   string `json:"machine_id"`   // which collector pod
	Raw         string `json:"raw,omitempty"`
}

// Store is a thin wrapper over *sql.DB guarded by a close-once mutex.
type Store struct {
	db *sql.DB

	closeMu sync.Mutex
	closed  bool
}

// Open creates or opens a SQLite database at the given path. The parent
// directory is created if missing. The connection is configured with WAL
// journaling and a busy-timeout suitable for single-process use.
func Open(ctx context.Context, dbPath string) (*Store, error) {
	if dbPath == "" {
		return nil, errors.New("store: db path is empty")
	}
	if dir := filepath.Dir(dbPath); dir != "" && dir != "." {
		// best-effort: caller is expected to create dirs, but we try
		// before sqlite3 opens the file to give a clearer error.
		_ = ensureDir(dir)
	}

	// _journal_mode=WAL: write-ahead log → readers don't block writers
	// _busy_timeout=5000: wait up to 5s on a locked write transaction
	// _synchronous=NORMAL: durability on commit, faster than FULL
	// _foreign_keys=on: reserved for future referenced tables
	dsn := fmt.Sprintf("file:%s?_journal_mode=WAL&_busy_timeout=5000&_synchronous=NORMAL&_foreign_keys=on", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("store: open: %w", err)
	}
	// SQLite is single-writer; limit to one writer + a few readers.
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	db.SetConnMaxIdleTime(2 * time.Minute)

	s := &Store{db: db}
	if err := s.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("store: migrate: %w", err)
	}
	return s, nil
}

// migrate creates the `events` table if it does not exist, and
// applies a one-shot upgrade to the v2 composite UNIQUE key.
//
// v1 → v2 (T21): the UNIQUE key extended from
//     (source, device_id, ts_ms, seq)
// to
//     (machine_id, source, device_id, ts_ms, seq)
// so that two service instances running in different physical rooms
// (主备机房 / 灾备演练) keep independent dedup namespaces. The
// machine_id column is also widened to NULLABLE so pre-T21 rows
// (machine_id = '') still collide correctly with each other — they
// share the empty-string bucket, which matches their v1 semantics
// (no two pre-T21 events could ever dedup-across a host either,
// because there was no per-host tagging).
//
// The migration uses the "create-new / copy-old / swap-names" pattern
// inside a single transaction. It is safe to re-run: if the v2 schema
// is already in place the table-shape probe at the top of
// ensureV2Schema returns immediately.
func (s *Store) migrate(ctx context.Context) error {
	const ddl = `
CREATE TABLE IF NOT EXISTS events (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    source       TEXT    NOT NULL,
    biz_type     TEXT    NOT NULL DEFAULT '',
    count        INTEGER NOT NULL DEFAULT 0,
    amount_total INTEGER NOT NULL DEFAULT 0,
    device_id    TEXT    NOT NULL DEFAULT '',
    ts_ms        INTEGER NOT NULL,
    seq          INTEGER NOT NULL DEFAULT 0,
    machine_id   TEXT    NOT NULL DEFAULT '',
    raw          TEXT    NOT NULL DEFAULT '',
    created_at   INTEGER NOT NULL DEFAULT (CAST(strftime('%s','now') AS INTEGER) * 1000),
    UNIQUE (source, device_id, ts_ms, seq)
);
CREATE INDEX IF NOT EXISTS idx_events_ts_ms   ON events (ts_ms);
CREATE INDEX IF NOT EXISTS idx_events_source  ON events (source);
CREATE INDEX IF NOT EXISTS idx_events_biztype ON events (biz_type);
`
	if _, err := s.db.ExecContext(ctx, ddl); err != nil {
		return err
	}
	return s.ensureV2Schema(ctx)
}

// ensureV2Schema is a one-shot T21 upgrade. It inspects the current
// `events` table to detect the v1 (machine_id NOT NULL, 4-column
// UNIQUE) shape and re-builds the table with the v2 shape
// (machine_id NULLABLE, 5-column UNIQUE). v2 deployments hit the
// no-op branch and pay only one extra pragma read per boot.
//
// Why not just ALTER TABLE? SQLite's ALTER cannot change a column
// from NOT NULL to NULL, nor can it redefine a UNIQUE constraint.
// The standard, safe way is to build a fresh table and copy rows.
func (s *Store) ensureV2Schema(ctx context.Context) error {
	already, err := s.isV2Schema(ctx)
	if err != nil {
		return fmt.Errorf("store: schema probe: %w", err)
	}
	if already {
		return nil
	}

	// Single transaction: build new, copy, swap, recreate indexes.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: migrate v2 begin: %w", err)
	}
	rolledBack := false
	defer func() {
		if !rolledBack {
			_ = tx.Rollback()
		}
	}()

	const createNew = `
CREATE TABLE events_v2 (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    source       TEXT    NOT NULL,
    biz_type     TEXT    NOT NULL DEFAULT '',
    count        INTEGER NOT NULL DEFAULT 0,
    amount_total INTEGER NOT NULL DEFAULT 0,
    device_id    TEXT    NOT NULL DEFAULT '',
    ts_ms        INTEGER NOT NULL,
    seq          INTEGER NOT NULL DEFAULT 0,
    machine_id   TEXT    DEFAULT '',
    raw          TEXT    NOT NULL DEFAULT '',
    created_at   INTEGER NOT NULL DEFAULT (CAST(strftime('%s','now') AS INTEGER) * 1000),
    UNIQUE (machine_id, source, device_id, ts_ms, seq)
);
`
	if _, err := tx.ExecContext(ctx, createNew); err != nil {
		return fmt.Errorf("store: migrate v2 create new: %w", err)
	}

	// COALESCE keeps the existing machine_id value (always '' pre-T21)
	// while allowing any future NULL to be normalized to '' for the
	// new UNIQUE constraint. SQLite's empty string and NULL are
	// distinct for the UNIQUE key — this is why v1 was NOT NULL and
	// v2 is NULLABLE; v1 callers (legacy data) wrote '' which is
	// preserved as '' in the new table.
	const copyOld = `
INSERT INTO events_v2
    (id, source, biz_type, count, amount_total, device_id, ts_ms, seq,
     machine_id, raw, created_at)
SELECT
    id, source, biz_type, count, amount_total, device_id, ts_ms, seq,
    COALESCE(machine_id, ''), raw, created_at
FROM events;
`
	if _, err := tx.ExecContext(ctx, copyOld); err != nil {
		return fmt.Errorf("store: migrate v2 copy: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `DROP TABLE events;`); err != nil {
		return fmt.Errorf("store: migrate v2 drop: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE events_v2 RENAME TO events;`); err != nil {
		return fmt.Errorf("store: migrate v2 rename: %w", err)
	}

	// Recreate the v1 indexes. The v2 table does not need a new
	// index on machine_id yet — RecentByMachine() filters in code
	// until the table size justifies a dedicated index (operator
	// decides via `EXPLAIN QUERY PLAN` if they care).
	const recreateIdx = `
CREATE INDEX IF NOT EXISTS idx_events_ts_ms   ON events (ts_ms);
CREATE INDEX IF NOT EXISTS idx_events_source  ON events (source);
CREATE INDEX IF NOT EXISTS idx_events_biztype ON events (biz_type);
`
	if _, err := tx.ExecContext(ctx, recreateIdx); err != nil {
		return fmt.Errorf("store: migrate v2 indexes: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store: migrate v2 commit: %w", err)
	}
	rolledBack = true
	return nil
}

// isV2Schema returns true iff the live `events` table has the v2
// UNIQUE constraint shape (5 columns, machine_id first). We probe
// by reading sqlite_master and comparing the SQL text — SQLite has
// no information_schema we can rely on across versions.
func (s *Store) isV2Schema(ctx context.Context) (bool, error) {
	var sqlText sql.NullString
	err := s.db.QueryRowContext(ctx,
		`SELECT sql FROM sqlite_master WHERE type='table' AND name='events'`,
	).Scan(&sqlText)
	if err != nil {
		if err == sql.ErrNoRows {
			return false, nil
		}
		return false, err
	}
	if !sqlText.Valid {
		return false, nil
	}
	low := toLowerASCII(sqlText.String)
	// v2 sign: "UNIQUE (machine_id, source, device_id, ts_ms, seq)"
	return containsToken(low, "unique (machine_id, source, device_id, ts_ms, seq)"), nil
}

// containsToken is a tiny case-insensitive substring check used by
// the schema probe. We don't pull in strings just for one Contains
// call; the rest of this file is intentionally stdlib-light.
func containsToken(haystack, needle string) bool {
	if len(needle) == 0 {
		return true
	}
	if len(haystack) < len(needle) {
		return false
	}
	for i := 0; i+len(needle) <= len(haystack); i++ {
		if haystack[i:i+len(needle)] == needle {
			return true
		}
	}
	return false
}

// toLowerASCII lowercases ASCII A-Z only. We only run it on
// schema-literal text we wrote ourselves, so this is safe and
// avoids the strings import.
func toLowerASCII(s string) string {
	b := make([]byte, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 32
		}
		b[i] = c
	}
	return string(b)
}

// Insert writes a single event. Returns true if the row was newly inserted,
// false if the composite key already existed (idempotent dedup).
//
// Errors other than the dedup path are propagated so the collector can
// MaxRawTextBytes is the cap on the raw column. Anything larger is
// truncated and tagged so the SQLite row stays compact (2 KiB * 1M
// rows ≈ 2 GB, well within the on-disk budget). Mirrors the
// collector-side caps in internal/collect/syslog and
// internal/collect/webhook so the three layers never disagree.
const MaxRawTextBytes = 2 * 1024

// ErrControlCharInRaw is returned when the raw_text contains a C0
// control byte (0x00-0x08 / 0x0B-0x0C / 0x0E-0x1F) that we don't
// know how to round-trip safely through SQLite TEXT. The collector
// should drop the event or reroute it to a quarantine sink; the
// store never silently mangles control bytes.
var ErrControlCharInRaw = errors.New("store: control character in raw_text")

// sanitizeRaw enforces the raw column contract:
//
//  1. If the string contains a C0 control byte, return
//     ErrControlCharInRaw. Caller must not write.
//  2. If the string is longer than MaxRawTextBytes, truncate and
//     append a marker. Caller MAY write (the audit line carries the
//     truncation event for forensic replay).
//
// sanitizeRaw emits an audit.Audit line for both the reject and
// truncate paths so the on-call dashboard's "parse-anomaly" counter
// includes store-level events, not just collector-level ones.
func (s *Store) sanitizeRaw(src, source string) (string, error) {
	if hasControlChar(src) {
		audit.Audit("store-insert", "parse-ctrl", source, "fail",
			map[string]any{"size": len(src), "reason": "control char in raw_text"})
		return "", ErrControlCharInRaw
	}
	if len(src) > MaxRawTextBytes {
		truncated := src[:MaxRawTextBytes] + "...[truncated@2KB]"
		audit.Audit("store-insert", "truncate", source, "warn",
			map[string]any{"size": len(src), "stored": len(truncated)})
		return truncated, nil
	}
	return src, nil
}

// hasControlChar mirrors the collector-side helper. Duplicated here
// so the store package doesn't import the collector packages (which
// would be a cycle once we extract a shared util).
func hasControlChar(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x09 {
			return true
		}
		switch c {
		case 0x0B, 0x0C:
			return true
		case 0x0E, 0x0F:
			return true
		case 0x10, 0x11, 0x12, 0x13:
			return true
		case 0x14, 0x15, 0x16, 0x17:
			return true
		case 0x18, 0x19, 0x1A, 0x1B:
			return true
		case 0x1C, 0x1D, 0x1E, 0x1F:
			return true
		}
	}
	return false
}

// log + decide whether to retry or skip. A PII-shaped payload is
// rejected up-front (ErrPIIField) so it never reaches SQLite.
func (s *Store) Insert(ctx context.Context, e Event) (bool, error) {
	if err := ValidateEvent(e); err != nil {
		return false, err
	}
	// Raw-text sanitization (T19): reject control chars outright,
	// truncate overlong bodies to MaxRawTextBytes. Both branches
	// emit an audit line so the dashboard sees store-level events
	// alongside collector-level ones.
	sanitized, err := s.sanitizeRaw(e.Raw, e.Source)
	if err != nil {
		return false, err
	}
	e.Raw = sanitized
	if e.TsMs == 0 {
		e.TsMs = time.Now().UnixMilli()
	}
	const q = `
INSERT OR IGNORE INTO events
  (source, biz_type, count, amount_total, device_id, ts_ms, seq, machine_id, raw)
VALUES
  (?, ?, ?, ?, ?, ?, ?, ?, ?)
`
	res, err := s.db.ExecContext(ctx, q,
		e.Source, e.BizType, e.Count, e.AmountTotal,
		e.DeviceID, e.TsMs, e.Seq, e.MachineID, e.Raw,
	)
	if err != nil {
		return false, fmt.Errorf("store: insert: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("store: rows affected: %w", err)
	}
	return n == 1, nil
}

// InsertBatch writes a slice of events inside a single transaction.
// All events are validated up-front; the first PII rejection aborts
// the whole batch and no rows are written (atomic on failure).
//
// Returns the number of NEWLY inserted rows. Duplicates inside the
// batch collapse to a single row thanks to INSERT OR IGNORE +
// the composite UNIQUE key. Callers that need per-row outcomes can
// call Insert in a loop; this method is the throughput path for
// bulk archive replays and replay-from-cold.
//
// On error, the transaction is rolled back. The store is left in a
// usable state for the next call.
func (s *Store) InsertBatch(ctx context.Context, batch []Event) (int, error) {
	if len(batch) == 0 {
		return 0, nil
	}
	// Pre-validate everything before opening the transaction so a
	// single bad row doesn't leave us with a half-applied batch.
	for i := range batch {
		if batch[i].TsMs == 0 {
			batch[i].TsMs = time.Now().UnixMilli()
		}
		if err := ValidateEvent(batch[i]); err != nil {
			return 0, fmt.Errorf("store: batch[%d]: %w", i, err)
		}
		// T19: raw_text sanitization is also per-row, not just on
		// the single Insert path. A batch with a control-char row
		// must abort cleanly (no half-applied writes).
		sanitized, err := s.sanitizeRaw(batch[i].Raw, batch[i].Source)
		if err != nil {
			return 0, fmt.Errorf("store: batch[%d]: %w", i, err)
		}
		batch[i].Raw = sanitized
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("store: begin tx: %w", err)
	}
	const q = `
INSERT OR IGNORE INTO events
  (source, biz_type, count, amount_total, device_id, ts_ms, seq, machine_id, raw)
VALUES
  (?, ?, ?, ?, ?, ?, ?, ?, ?)
`
	stmt, err := tx.PrepareContext(ctx, q)
	if err != nil {
		_ = tx.Rollback()
		return 0, fmt.Errorf("store: prepare: %w", err)
	}
	defer stmt.Close()

	inserted := 0
	for i := range batch {
		e := batch[i]
		res, err := stmt.ExecContext(ctx,
			e.Source, e.BizType, e.Count, e.AmountTotal,
			e.DeviceID, e.TsMs, e.Seq, e.MachineID, e.Raw,
		)
		if err != nil {
			_ = tx.Rollback()
			return 0, fmt.Errorf("store: batch[%d] exec: %w", i, err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			_ = tx.Rollback()
			return 0, fmt.Errorf("store: batch[%d] rows: %w", i, err)
		}
		inserted += int(n)
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("store: commit: %w", err)
	}
	return inserted, nil
}

// Recent returns up to `limit` events ordered newest-first.
// Used by the /api/events query endpoint and the SSE stream seed.
func (s *Store) Recent(ctx context.Context, limit int) ([]Event, error) {
	if limit <= 0 || limit > 1000 {
		limit = 50
	}
	const q = `
SELECT source, biz_type, count, amount_total, device_id,
       ts_ms, seq, machine_id, raw
FROM events
ORDER BY ts_ms DESC, id DESC
LIMIT ?
`
	rows, err := s.db.QueryContext(ctx, q, limit)
	if err != nil {
		return nil, fmt.Errorf("store: recent: %w", err)
	}
	defer rows.Close()
	out := make([]Event, 0, limit)
	for rows.Next() {
		var e Event
		if err := rows.Scan(
			&e.Source, &e.BizType, &e.Count, &e.AmountTotal,
			&e.DeviceID, &e.TsMs, &e.Seq, &e.MachineID, &e.Raw,
		); err != nil {
			return nil, fmt.Errorf("store: scan: %w", err)
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: rows: %w", err)
	}
	return out, nil
}

// RecentByMachine is the T21 multi-host variant of Recent. When
// machineID is non-empty, only events with that exact machine_id are
// returned. An empty machineID is treated as "all hosts" and is
// equivalent to Recent(); we still funnel both through this method so
// the call site doesn't need a branch.
//
// Ordering is newest-first by ts_ms, id DESC, identical to Recent().
func (s *Store) RecentByMachine(ctx context.Context, limit int, machineID string) ([]Event, error) {
	if limit <= 0 || limit > 1000 {
		limit = 50
	}
	if machineID == "" {
		return s.Recent(ctx, limit)
	}
	const q = `
SELECT source, biz_type, count, amount_total, device_id,
       ts_ms, seq, machine_id, raw
FROM events
WHERE machine_id = ?
ORDER BY ts_ms DESC, id DESC
LIMIT ?
`
	rows, err := s.db.QueryContext(ctx, q, machineID, limit)
	if err != nil {
		return nil, fmt.Errorf("store: recent by machine: %w", err)
	}
	defer rows.Close()
	out := make([]Event, 0, limit)
	for rows.Next() {
		var e Event
		if err := rows.Scan(
			&e.Source, &e.BizType, &e.Count, &e.AmountTotal,
			&e.DeviceID, &e.TsMs, &e.Seq, &e.MachineID, &e.Raw,
		); err != nil {
			return nil, fmt.Errorf("store: scan (by machine): %w", err)
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: rows (by machine): %w", err)
	}
	return out, nil
}

// EventFilter bounds the T25 /api/events query. Empty fields are
// treated as "no filter". fromMs / toMs are inclusive; either may be
// zero to disable that side of the window.
type EventFilter struct {
	FromMs    int64
	ToMs      int64
	Source    string
	MachineID string
	Limit     int
	Offset    int
}

// QueryFiltered is the T25 paginated /api/events back-end. The
// filters compose with AND semantics; a zero Time disables the
// corresponding bound. Results are ordered newest-first by ts_ms
// and id, matching the in-memory Recent() ordering. An absent
// match returns an empty slice (not nil) so the JSON encoder emits
// `[]` rather than `null` on the wire.
func (s *Store) QueryFiltered(ctx context.Context, f EventFilter) ([]Event, error) {
	if f.Limit <= 0 || f.Limit > 1000 {
		f.Limit = 100
	}
	if f.Offset < 0 {
		f.Offset = 0
	}
	var (
		clauses []string
		args    []any
	)
	if f.FromMs > 0 {
		clauses = append(clauses, "ts_ms >= ?")
		args = append(args, f.FromMs)
	}
	if f.ToMs > 0 {
		clauses = append(clauses, "ts_ms <= ?")
		args = append(args, f.ToMs)
	}
	if f.Source != "" {
		clauses = append(clauses, "source = ?")
		args = append(args, f.Source)
	}
	if f.MachineID != "" {
		clauses = append(clauses, "machine_id = ?")
		args = append(args, f.MachineID)
	}
	where := ""
	if len(clauses) > 0 {
		where = "WHERE " + strings.Join(clauses, " AND ")
	}
	q := fmt.Sprintf(`
SELECT source, biz_type, count, amount_total, device_id,
       ts_ms, seq, machine_id, raw
FROM events
%s
ORDER BY ts_ms DESC, id DESC
LIMIT ? OFFSET ?
`, where)
	args = append(args, f.Limit, f.Offset)
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("store: query: %w", err)
	}
	defer rows.Close()
	out := make([]Event, 0, f.Limit)
	for rows.Next() {
		var e Event
		if err := rows.Scan(
			&e.Source, &e.BizType, &e.Count, &e.AmountTotal,
			&e.DeviceID, &e.TsMs, &e.Seq, &e.MachineID, &e.Raw,
		); err != nil {
			return nil, fmt.Errorf("store: scan (filtered): %w", err)
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: rows (filtered): %w", err)
	}
	return out, nil
}

// Count returns the total number of stored events. Used by /healthz
// once readiness probes land in T16.
func (s *Store) Count(ctx context.Context) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events`).Scan(&n)
	if err != nil {
		return 0, err
	}
	return n, nil
}

// Conn returns the underlying *sql.DB so adjacent packages (learn,
// detect, query) can run read-only queries without a per-call
// roundtrip through the Store façade. The returned handle is owned
// by the Store — callers MUST NOT call Close on it. The Store's
// close-once mutex does not protect external queries; callers are
// expected to be read-only.
func (s *Store) Conn() *sql.DB {
	return s.db
}

// Close releases the underlying connection pool. Idempotent.
func (s *Store) Close() error {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.db.Close()
}

// ensureDir is a tiny helper kept local to avoid pulling os.MkdirAll
// semantics out of the package import graph.
func ensureDir(p string) error {
	if p == "" {
		return nil
	}
	return mkdirAll(p, 0o755)
}
