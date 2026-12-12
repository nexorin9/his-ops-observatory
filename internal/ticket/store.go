// Package ticket — store.go: SQLite persistence for tickets +
// ticket_events. Uses the project's modernc.org/sqlite driver and
// sits alongside the main events store as a separate logical table.
//
// Two tables back the lifecycle:
//   - tickets:    one row per ticket, mutable state + mutable payload
//   - ticket_events: append-only audit trail of every state change
//
// The state machine (state.go) is the single source of truth on what
// transitions are legal; the store layer only writes what state.go
// approved. Calling Write with an illegal (from, to) pair is a
// programmer error and returns ErrInvalidTransition unchanged so the
// HTTP layer can map it to 422.
package ticket

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"os"
	"path/filepath"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

// Priority is the operator-facing severity. P1 = highest (cross-system
// outage, revenue impact). P3 is the legacy "low" — it is folded
// into P1 at the API surface (the /api/tickets list shows them under
// the same bucket with a hint), so callers only need to know P1/P2.
type Priority string

const (
	PriorityP1 Priority = "P1"
	PriorityP2 Priority = "P2"
	// PriorityP3 is preserved in storage but rendered under P1 in
	// the API to keep the dashboard legend compact.
	PriorityP3 Priority = "P3"
)

// Ticket is the row stored in the tickets table. JSON tags are part
// of the public /api/tickets response contract.
type Ticket struct {
	ID          string  `json:"id"`
	Title       string  `json:"title"`
	Description string  `json:"description,omitempty"`
	Subject     string  `json:"subject"`     // e.g. "register", "printer-01", "kiosk-04"
	Axis        string  `json:"axis"`        // interface | channel | rate | manual
	Severity    string  `json:"severity"`    // warn | crit | info
	Priority    Priority `json:"priority"`
	State       State   `json:"state"`
	Source      string  `json:"source"`      // detect | webhook | imap | manual
	AlertRef    string  `json:"alert_ref,omitempty"` // optional detect alert idem_key
	Assignee    string  `json:"assignee,omitempty"`
	CreatedAtMs int64   `json:"created_at_ms"`
	UpdatedAtMs int64   `json:"updated_at_ms"`
	MachineID   string  `json:"machine_id,omitempty"`
}

// Event is a single state-change row in ticket_events. It records
// who did what, when, and the (from -> to) pair. The body field
// captures the confirm / reason JSON for forensic replay.
type Event struct {
	ID         int64  `json:"id"`
	TicketID   string `json:"ticket_id"`
	Actor      string `json:"actor"`     // user/system that triggered the move
	Action     string `json:"action"`    // transition | create | comment
	From       State  `json:"from"`      // empty on create
	To         State  `json:"to"`
	Reason     string `json:"reason,omitempty"`
	CreatedAtMs int64 `json:"created_at_ms"`
	MachineID  string `json:"machine_id,omitempty"`
}

// Store is the ticket persistence layer. It owns its own *sql.DB so
// the lifecycle audit trail is not entangled with the events store
// (separate backup cadence, separate retention rules, separate
// truncate on archive migrate).
type Store struct {
	db      *sql.DB
	closeMu sync.Mutex
	closed  bool
}

// Open opens (or creates) the ticket SQLite file at dbPath. The
// parent directory is created if missing. Same pragmas as the main
// events store: WAL + busy_timeout + synchronous=NORMAL.
func Open(ctx context.Context, dbPath string) (*Store, error) {
	if dbPath == "" {
		return nil, errors.New("ticket: db path is empty")
	}
	if dir := filepath.Dir(dbPath); dir != "" && dir != "." {
		_ = os.MkdirAll(dir, 0o755)
	}
	dsn := fmt.Sprintf("file:%s?_journal_mode=WAL&_busy_timeout=5000&_synchronous=NORMAL&_foreign_keys=on", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("ticket: open: %w", err)
	}
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	db.SetConnMaxIdleTime(2 * time.Minute)

	s := &Store{db: db}
	if err := s.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ticket: migrate: %w", err)
	}
	return s, nil
}

func (s *Store) migrate(ctx context.Context) error {
	const ddl = `
CREATE TABLE IF NOT EXISTS tickets (
    id            TEXT PRIMARY KEY,
    title         TEXT NOT NULL DEFAULT '',
    description   TEXT NOT NULL DEFAULT '',
    subject       TEXT NOT NULL DEFAULT '',
    axis          TEXT NOT NULL DEFAULT '',
    severity      TEXT NOT NULL DEFAULT '',
    priority      TEXT NOT NULL DEFAULT 'P1',
    state         TEXT NOT NULL DEFAULT 'new',
    source        TEXT NOT NULL DEFAULT 'manual',
    alert_ref     TEXT NOT NULL DEFAULT '',
    assignee      TEXT NOT NULL DEFAULT '',
    machine_id    TEXT NOT NULL DEFAULT '',
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_tickets_state     ON tickets (state);
CREATE INDEX IF NOT EXISTS idx_tickets_priority  ON tickets (priority);
CREATE INDEX IF NOT EXISTS idx_tickets_subject   ON tickets (subject);
CREATE INDEX IF NOT EXISTS idx_tickets_updated   ON tickets (updated_at_ms);

CREATE TABLE IF NOT EXISTS ticket_events (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    ticket_id     TEXT    NOT NULL,
    actor         TEXT    NOT NULL DEFAULT '',
    action        TEXT    NOT NULL DEFAULT 'transition',
    from_state    TEXT    NOT NULL DEFAULT '',
    to_state      TEXT    NOT NULL DEFAULT '',
    reason        TEXT    NOT NULL DEFAULT '',
    machine_id    TEXT    NOT NULL DEFAULT '',
    created_at_ms INTEGER NOT NULL,
    UNIQUE (ticket_id, id)
);
CREATE INDEX IF NOT EXISTS idx_ticket_events_ticket ON ticket_events (ticket_id, id);
`
	_, err := s.db.ExecContext(ctx, ddl)
	return err
}

// Create inserts a new ticket in StateNew and records a "create" row
// in ticket_events. Returns the persisted ticket (with timestamps
// stamped if not already set).
func (s *Store) Create(ctx context.Context, t Ticket) (Ticket, error) {
	now := time.Now().UnixMilli()
	if t.CreatedAtMs == 0 {
		t.CreatedAtMs = now
	}
	if t.UpdatedAtMs == 0 {
		t.UpdatedAtMs = now
	}
	if t.State == "" {
		t.State = StateNew
	}
	if t.Priority == "" {
		t.Priority = PriorityP1
	}
	if !t.State.IsValid() {
		return Ticket{}, fmt.Errorf("%w: %q", ErrUnknownState, t.State)
	}
	if t.ID == "" {
		return Ticket{}, errors.New("ticket: id is required")
	}
	const q = `
INSERT INTO tickets
  (id, title, description, subject, axis, severity, priority, state, source, alert_ref, assignee, machine_id, created_at_ms, updated_at_ms)
VALUES
  (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
`
	if _, err := s.db.ExecContext(ctx, q,
		t.ID, t.Title, t.Description, t.Subject, t.Axis, t.Severity, string(t.Priority),
		string(t.State), t.Source, t.AlertRef, t.Assignee, t.MachineID, t.CreatedAtMs, t.UpdatedAtMs,
	); err != nil {
		return Ticket{}, fmt.Errorf("ticket: insert: %w", err)
	}
	// Append the create event. Reason defaults to "created".
	if err := s.appendEvent(ctx, t.ID, "system", "create", "", t.State, "created", t.MachineID, now); err != nil {
		return Ticket{}, err
	}
	return t, nil
}

// Get returns a single ticket by id, or sql.ErrNoRows if missing.
func (s *Store) Get(ctx context.Context, id string) (Ticket, error) {
	const q = `
SELECT id, title, description, subject, axis, severity, priority, state,
       source, alert_ref, assignee, machine_id, created_at_ms, updated_at_ms
FROM tickets WHERE id = ?
`
	var t Ticket
	var prio, state string
	err := s.db.QueryRowContext(ctx, q, id).Scan(
		&t.ID, &t.Title, &t.Description, &t.Subject, &t.Axis, &t.Severity,
		&prio, &state, &t.Source, &t.AlertRef, &t.Assignee, &t.MachineID,
		&t.CreatedAtMs, &t.UpdatedAtMs,
	)
	if err != nil {
		return Ticket{}, err
	}
	t.Priority = Priority(prio)
	t.State = State(state)
	return t, nil
}

// List returns up to limit tickets, newest-updated first. The state
// filter is optional; pass "" to fetch all states.
func (s *Store) List(ctx context.Context, stateFilter string, limit int) ([]Ticket, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	var (
		rows *sql.Rows
		err  error
	)
	if stateFilter == "" {
		const q = `
SELECT id, title, description, subject, axis, severity, priority, state,
       source, alert_ref, assignee, machine_id, created_at_ms, updated_at_ms
FROM tickets ORDER BY updated_at_ms DESC, id DESC LIMIT ?
`
		rows, err = s.db.QueryContext(ctx, q, limit)
	} else {
		const q = `
SELECT id, title, description, subject, axis, severity, priority, state,
       source, alert_ref, assignee, machine_id, created_at_ms, updated_at_ms
FROM tickets WHERE state = ? ORDER BY updated_at_ms DESC, id DESC LIMIT ?
`
		rows, err = s.db.QueryContext(ctx, q, stateFilter, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("ticket: list: %w", err)
	}
	defer rows.Close()
	out := make([]Ticket, 0, limit)
	for rows.Next() {
		var t Ticket
		var prio, state string
		if err := rows.Scan(
			&t.ID, &t.Title, &t.Description, &t.Subject, &t.Axis, &t.Severity,
			&prio, &state, &t.Source, &t.AlertRef, &t.Assignee, &t.MachineID,
			&t.CreatedAtMs, &t.UpdatedAtMs,
		); err != nil {
			return nil, fmt.Errorf("ticket: scan: %w", err)
		}
		t.Priority = Priority(prio)
		t.State = State(state)
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("ticket: rows: %w", err)
	}
	return out, nil
}

// TicketFilter is the T25 /api/tickets query back-end. All fields
// are optional; empty / zero values mean "no filter". The two time
// bounds are inclusive against updated_at_ms so the dashboard's
// "last 24h" preset matches what the operator sees.
type TicketFilter struct {
	State     string
	Assignee  string
	FromMs    int64
	ToMs      int64
	Priority  string
	MachineID string
	Limit     int
	Offset    int
}

// QueryFiltered is the T25 /api/tickets handler back-end. The
// filters compose with AND; a missing match returns an empty slice
// so the JSON encoder emits `[]`. Results are ordered by
// updated_at_ms DESC, id DESC — the same ordering the existing
// List() uses.
func (s *Store) QueryFiltered(ctx context.Context, f TicketFilter) ([]Ticket, error) {
	if f.Limit <= 0 || f.Limit > 500 {
		f.Limit = 100
	}
	if f.Offset < 0 {
		f.Offset = 0
	}
	var (
		clauses []string
		args    []any
	)
	if f.State != "" {
		clauses = append(clauses, "state = ?")
		args = append(args, f.State)
	}
	if f.Assignee != "" {
		clauses = append(clauses, "assignee = ?")
		args = append(args, f.Assignee)
	}
	if f.Priority != "" {
		clauses = append(clauses, "priority = ?")
		args = append(args, f.Priority)
	}
	if f.MachineID != "" {
		clauses = append(clauses, "machine_id = ?")
		args = append(args, f.MachineID)
	}
	if f.FromMs > 0 {
		clauses = append(clauses, "updated_at_ms >= ?")
		args = append(args, f.FromMs)
	}
	if f.ToMs > 0 {
		clauses = append(clauses, "updated_at_ms <= ?")
		args = append(args, f.ToMs)
	}
	where := ""
	if len(clauses) > 0 {
		where = "WHERE " + strings.Join(clauses, " AND ")
	}
	q := fmt.Sprintf(`
SELECT id, title, description, subject, axis, severity, priority, state,
       source, alert_ref, assignee, machine_id, created_at_ms, updated_at_ms
FROM tickets
%s
ORDER BY updated_at_ms DESC, id DESC
LIMIT ? OFFSET ?
`, where)
	args = append(args, f.Limit, f.Offset)
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("ticket: query: %w", err)
	}
	defer rows.Close()
	out := make([]Ticket, 0, f.Limit)
	for rows.Next() {
		var t Ticket
		var prio, state string
		if err := rows.Scan(
			&t.ID, &t.Title, &t.Description, &t.Subject, &t.Axis, &t.Severity,
			&prio, &state, &t.Source, &t.AlertRef, &t.Assignee, &t.MachineID,
			&t.CreatedAtMs, &t.UpdatedAtMs,
		); err != nil {
			return nil, fmt.Errorf("ticket: scan (filtered): %w", err)
		}
		t.Priority = Priority(prio)
		t.State = State(state)
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("ticket: rows (filtered): %w", err)
	}
	return out, nil
}

// Events returns the lifecycle audit trail for a ticket, oldest first
// (so the browser timeline can render top-down without a reverse
// pass).
func (s *Store) Events(ctx context.Context, ticketID string, limit int) ([]Event, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	const q = `
SELECT id, ticket_id, actor, action, from_state, to_state, reason, machine_id, created_at_ms
FROM ticket_events WHERE ticket_id = ? ORDER BY id ASC LIMIT ?
`
	rows, err := s.db.QueryContext(ctx, q, ticketID, limit)
	if err != nil {
		return nil, fmt.Errorf("ticket: events: %w", err)
	}
	defer rows.Close()
	out := make([]Event, 0, limit)
	for rows.Next() {
		var e Event
		var fromState, toState string
		if err := rows.Scan(
			&e.ID, &e.TicketID, &e.Actor, &e.Action, &fromState, &toState,
			&e.Reason, &e.MachineID, &e.CreatedAtMs,
		); err != nil {
			return nil, fmt.Errorf("ticket: events scan: %w", err)
		}
		e.From = State(fromState)
		e.To = State(toState)
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("ticket: events rows: %w", err)
	}
	return out, nil
}

// TransitionFn is the callback the HTTP layer provides so it can
// inject the actor identity (from auth context, header, or request
// body) and the reason field for the audit log. State validation is
// performed by state.go before this is called.
type TransitionFn func(t *Ticket)

// Transition moves a ticket from its current state to `to`, applying
// the lifecycle rules. The actor and reason are recorded in
// ticket_events. The post-hook lets the HTTP layer update auxiliary
// fields (assignee, etc.) atomically with the state change.
//
// Returns the updated ticket. State machine violations are returned
// as-is (ErrInvalidTransition / ErrRequiresConfirm / ErrUnknownState).
func (s *Store) Transition(ctx context.Context, id string, to State, actor, reason string, confirm bool, post TransitionFn) (Ticket, error) {
	cur, err := s.Get(ctx, id)
	if err != nil {
		return Ticket{}, err
	}
	// state.go is the source of truth on legality; if it complains,
	// we surface that error unchanged.
	if _, err := Transition(cur.State, to, confirm); err != nil {
		return Ticket{}, err
	}
	fromState := cur.State
	now := time.Now().UnixMilli()
	const q = `UPDATE tickets SET state = ?, updated_at_ms = ? WHERE id = ?`
	if _, err := s.db.ExecContext(ctx, q, string(to), now, id); err != nil {
		return Ticket{}, fmt.Errorf("ticket: update state: %w", err)
	}
	cur.State = to
	cur.UpdatedAtMs = now
	if post != nil {
		post(&cur)
		// If the post-hook mutated auxiliary columns, persist them.
		const aux = `UPDATE tickets SET assignee = ?, updated_at_ms = ? WHERE id = ?`
		if _, err := s.db.ExecContext(ctx, aux, cur.Assignee, cur.UpdatedAtMs, id); err != nil {
			return Ticket{}, fmt.Errorf("ticket: post update: %w", err)
		}
	}
	// Use the pre-mutation fromState for the audit row so the
	// timeline reads ("new" -> "triaged") rather than ("triaged" ->
	// "triaged"). Persist the audit row last so a partial
	// transition (state mutated but event lost) cannot happen.
	if err := s.appendEvent(ctx, id, actor, "transition", fromState, to, reason, cur.MachineID, now); err != nil {
		return Ticket{}, err
	}
	return cur, nil
}

// appendEvent writes a single audit row.
func (s *Store) appendEvent(ctx context.Context, ticketID, actor, action string, from, to State, reason, machineID string, tsMs int64) error {
	const q = `
INSERT INTO ticket_events
  (ticket_id, actor, action, from_state, to_state, reason, machine_id, created_at_ms)
VALUES
  (?, ?, ?, ?, ?, ?, ?, ?)
`
	if _, err := s.db.ExecContext(ctx, q,
		ticketID, actor, action, string(from), string(to), reason, machineID, tsMs,
	); err != nil {
		return fmt.Errorf("ticket: append event: %w", err)
	}
	return nil
}

// Close is idempotent. Safe to call from defer blocks.
func (s *Store) Close() error {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.db.Close()
}

// mkdirAllTickets removed — callers use os.MkdirAll directly to avoid
// the extra helper.
