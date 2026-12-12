// Package audit — single-purpose structured audit logger for the
// ticket lifecycle (and later: state-changing HTTP handlers).
//
// Each Write call produces ONE line of JSON to logs/audit.log
// (or any io.Writer injected via New). Fields are emitted in a
// fixed, alphabetically-sorted order so two audits of the same kind
// are byte-identical and easy to diff / grep.
//
// Required fields on every line:
//
//	ts        RFC3339Nano timestamp (UTC)
//	kind      one of {ticket-create, ticket-transition, ticket-confirm}
//	actor     the principal that performed the action
//	action    the verb (create / transition / confirm)
//	ticket_id the ticket the audit row refers to
//	from      source state ("" for create)
//	to        target state
//
// Optional fields (reason, machine_id, priority, severity) are
// appended in sorted order when non-empty so the common case still
// produces a clean row.
package audit

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// Kind constants — keep the vocabulary closed so downstream grep
// stays predictable.
const (
	KindTicketCreate     = "ticket-create"
	KindTicketTransition = "ticket-transition"
	KindTicketConfirm    = "ticket-confirm"
	// KindArchiveMigrate is emitted by the cold-archive migrator after
	// each scheduled run so the on-call can grep "when did the last
	// 30-day sweep fire and how many rows did it move". Distinct from
	// ticket-* because archive touches events, not the ticket pool.
	KindArchiveMigrate = "archive-migrate"
	// KindWeeklyGenerated is emitted by the weekly-draft aggregator
	// (T26) every time a 7-day Markdown summary is written to
	// data/weekly/YYYY-WW.md. Distinct from archive-* because the
	// weekly summary is a read-only rollup produced for the on-call
	// to paste into 院内 OA / 邮件 / 微信群 — it does not move rows.
	KindWeeklyGenerated = "weekly-generated"
	// KindHealthDegraded is emitted by the score/alert check (T27)
	// when the daily overall health score has been below 60 for 3
	// consecutive days. Distinct from the other kinds because the
	// trigger source is a long-window rollup, not a single event.
	// Downstream grep "kind=health-degraded" lights up the on-call's
	// monthly review of slow-burn degradations.
	KindHealthDegraded = "health-degraded"
)

// Entry is a typed audit record. Pass to Write; fields are rendered
// in a fixed order regardless of map iteration.
type Entry struct {
	Kind      string
	Actor     string
	Action    string
	TicketID  string
	From      string
	To        string
	Reason    string // optional
	MachineID string // optional
	Priority  string // optional
	Severity  string // optional
}

// Writer is the audit log sink. Construct via New (file-backed) or
// NewWithWriter (in-memory for tests). Safe for concurrent use.
type Writer struct {
	w        io.Writer
	mu       sync.Mutex
	nowFn    func() time.Time
	logDir   string // when non-empty, New used this dir; Close() does NOT remove the file
	filePath string // when non-empty, New opened this file; Close() will close it
}

// New opens (or creates) logs/audit.log under dataDir and returns a
// Writer that appends to it. The directory is created if missing.
// The Writer is safe for concurrent use; each Write is a single
// Write call guarded by a mutex.
func New(dataDir string) (*Writer, error) {
	if dataDir == "" {
		return nil, fmt.Errorf("audit: dataDir is empty")
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("audit: mkdir %s: %w", dataDir, err)
	}
	path := filepath.Join(dataDir, "audit.log")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("audit: open %s: %w", path, err)
	}
	return &Writer{
		w:        f,
		nowFn:    time.Now,
		logDir:   dataDir,
		filePath: path,
	}, nil
}

// NewWithWriter wraps an arbitrary io.Writer. Used in tests so the
// audit output can be captured without touching the filesystem.
func NewWithWriter(w io.Writer) *Writer {
	return &Writer{
		w:     w,
		nowFn: time.Now,
	}
}

// SetClock injects a deterministic clock — test seam.
func (a *Writer) SetClock(fn func() time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.nowFn = fn
}

// Write emits a single audit line. The output is JSON, exactly one
// line, terminated by \n. Fields are emitted in a stable, sorted
// order so a downstream diff / alert is deterministic.
func (a *Writer) Write(e Entry) error {
	now := a.nowFn().UTC().Format(time.RFC3339Nano)
	// Build a map for json.Marshal, but control key order so the
	// output is deterministic. We do this by marshalling into a
	// map and then re-encoding with sorted keys via a custom
	// approach: build the JSON byte-by-byte.
	pairs := map[string]string{
		"ts":        now,
		"kind":      e.Kind,
		"actor":     e.Actor,
		"action":    e.Action,
		"ticket_id": e.TicketID,
		"from":      e.From,
		"to":        e.To,
	}
	if e.Reason != "" {
		pairs["reason"] = e.Reason
	}
	if e.MachineID != "" {
		pairs["machine_id"] = e.MachineID
	}
	if e.Priority != "" {
		pairs["priority"] = e.Priority
	}
	if e.Severity != "" {
		pairs["severity"] = e.Severity
	}

	keys := make([]string, 0, len(pairs))
	for k := range pairs {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	// json.Marshal the map then re-emit in sorted order would be
	// simpler, but the field-set is small enough that we serialize
	// key-by-key to keep the on-disk shape identical to other
	// audit writers in the project (e.g. snmp fallback).
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		v, _ := json.Marshal(pairs[k]) // safe: pairs values are strings
		parts = append(parts, fmt.Sprintf("%q:%s", k, string(v)))
	}
	line := "{" + joinComma(parts) + "}\n"

	a.mu.Lock()
	defer a.mu.Unlock()
	_, err := a.w.Write([]byte(line))
	return err
}

// Close releases the underlying file when New was used. Idempotent
// and safe to call on a NewWithWriter instance (no-op).
func (a *Writer) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.filePath == "" {
		return nil
	}
	if c, ok := a.w.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

// FilePath returns the audit log file path (empty when NewWithWriter
// was used). Useful for /api/admin/audit consumers and for the test
// harness to read back the audit log.
func (a *Writer) FilePath() string {
	return a.filePath
}

// joinComma is a tiny helper to avoid pulling strings.Join into a
// package that already has fmt in its import set.
func joinComma(parts []string) string {
	if len(parts) == 0 {
		return ""
	}
	out := parts[0]
	for i := 1; i < len(parts); i++ {
		out += "," + parts[i]
	}
	return out
}
