// Package tests — ticket_state_test.go: 5-state ticket machine
// contract. Verifies that the state machine (state.go) and the
// persistence layer (store.go) agree on what is legal, and that
// the HTTP confirm guard is wired correctly at the package level.
//
// Run with:
//   cd his-ops-observatory
//   go test ./tests/... -run TestTicket -v
package tests

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"his-ops-observatory/internal/ticket"
)

// TestTicket_StateMachineLegal: enumerate every legal (from, to) pair
// from the canonical table and assert Transition() returns the
// target state and no error. Self-transitions are illegal and are
// covered separately.
func TestTicket_StateMachineLegal(t *testing.T) {
	legal := []struct {
		from, to ticket.State
	}{
		{ticket.StateNew, ticket.StateTriaged},
		{ticket.StateNew, ticket.StateClosed},
		{ticket.StateTriaged, ticket.StateDispatched},
		{ticket.StateTriaged, ticket.StateNew},
		{ticket.StateTriaged, ticket.StateClosed},
		{ticket.StateDispatched, ticket.StateResolved},
		{ticket.StateDispatched, ticket.StateTriaged},
		{ticket.StateResolved, ticket.StateClosed},
		{ticket.StateResolved, ticket.StateDispatched},
	}
	for _, c := range legal {
		got, err := ticket.Transition(c.from, c.to, true /* confirm */)
		if err != nil {
			t.Errorf("legal %s -> %s: unexpected err=%v", c.from, c.to, err)
		}
		if got != c.to {
			t.Errorf("legal %s -> %s: got=%q want=%q", c.from, c.to, got, c.to)
		}
	}
}

// TestTicket_StateMachineIllegal: six representative illegal moves.
// The error MUST wrap ErrInvalidTransition so the HTTP layer can
// map it to 422 Unprocessable Entity with errors.Is.
func TestTicket_StateMachineIllegal(t *testing.T) {
	illegal := []struct {
		from, to ticket.State
	}{
		{ticket.StateNew, ticket.StateDispatched},     // skip triage
		{ticket.StateNew, ticket.StateResolved},       // skip entire flow
		{ticket.StateClosed, ticket.StateNew},         // terminal
		{ticket.StateClosed, ticket.StateTriaged},     // terminal
		{ticket.StateDispatched, ticket.StateNew},     // no shortcut back
		{ticket.StateResolved, ticket.StateTriaged},   // no demotion
	}
	for _, c := range illegal {
		_, err := ticket.Transition(c.from, c.to, true /* confirm */)
		if err == nil {
			t.Errorf("illegal %s -> %s: expected error, got nil", c.from, c.to)
			continue
		}
		if !errors.Is(err, ticket.ErrInvalidTransition) {
			t.Errorf("illegal %s -> %s: err=%v does not wrap ErrInvalidTransition",
				c.from, c.to, err)
		}
	}
}

// TestTicket_SelfTransitions: self-moves are not legal — a state
// transition must change something. closed -> closed is the most
// common offender (a retry from the browser).
func TestTicket_SelfTransitions(t *testing.T) {
	for _, s := range ticket.AllStates() {
		_, err := ticket.Transition(s, s, true)
		if !errors.Is(err, ticket.ErrInvalidTransition) {
			t.Errorf("self %s -> %s: expected ErrInvalidTransition, got %v", s, s, err)
		}
	}
}

// TestTicket_DispatchedRequiresConfirm: the only transition that
// takes a second signal is triaged -> dispatched. Without
// confirm=true the package returns ErrRequiresConfirm (mapped to
// 422 by the HTTP layer). With confirm=true the move is legal.
func TestTicket_DispatchedRequiresConfirm(t *testing.T) {
	_, errNo := ticket.Transition(ticket.StateTriaged, ticket.StateDispatched, false)
	if !errors.Is(errNo, ticket.ErrRequiresConfirm) {
		t.Errorf("triaged -> dispatched without confirm: expected ErrRequiresConfirm, got %v", errNo)
	}
	got, errYes := ticket.Transition(ticket.StateTriaged, ticket.StateDispatched, true)
	if errYes != nil {
		t.Errorf("triaged -> dispatched with confirm: unexpected err=%v", errYes)
	}
	if got != ticket.StateDispatched {
		t.Errorf("triaged -> dispatched with confirm: got=%q", got)
	}
}

// TestTicket_UnknownStateRejected: bogus state names must be rejected
// at the package boundary so the HTTP layer can return 400 cleanly.
func TestTicket_UnknownStateRejected(t *testing.T) {
	_, err := ticket.Transition(ticket.StateNew, ticket.State("bogus"), true)
	if !errors.Is(err, ticket.ErrUnknownState) {
		t.Errorf("expected ErrUnknownState, got %v", err)
	}
}

// TestTicket_StoreEndToEnd: drive the full lifecycle through the
// SQLite store (Create -> triage -> dispatch -> resolve -> close)
// and verify the ticket_events table holds the right shape (one
// create + four transitions = five rows).
func TestTicket_StoreEndToEnd(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "tickets.db")
	ctx := context.Background()

	st, err := ticket.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open ticket store: %v", err)
	}
	defer func() { _ = st.Close() }()

	cur, err := st.Create(ctx, ticket.Ticket{
		ID:        "T-2026-10-17-0001",
		Title:     "register view drop on 主院区",
		Subject:   "register",
		Axis:      "interface",
		Severity:  "warn",
		Priority:  ticket.PriorityP1,
		Source:    "detect",
		AlertRef:  "idem:abc",
		MachineID: "hisops-01",
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if cur.State != ticket.StateNew {
		t.Fatalf("create: state=%q want=new", cur.State)
	}

	// new -> triaged (no confirm needed)
	cur, err = st.Transition(ctx, cur.ID, ticket.StateTriaged, "zhao.yj", "看了，主备都断", false, nil)
	if err != nil {
		t.Fatalf("new -> triaged: %v", err)
	}
	if cur.State != ticket.StateTriaged {
		t.Fatalf("triaged: state=%q", cur.State)
	}

	// triaged -> dispatched: confirm must be true
	_, errNo := st.Transition(ctx, cur.ID, ticket.StateDispatched, "zhao.yj", "转工程师", false, nil)
	if !errors.Is(errNo, ticket.ErrRequiresConfirm) {
		t.Fatalf("dispatched w/o confirm: expected ErrRequiresConfirm, got %v", errNo)
	}
	cur, err = st.Transition(ctx, cur.ID, ticket.StateDispatched, "zhao.yj", "转工程师", true, nil)
	if err != nil {
		t.Fatalf("dispatched w/ confirm: %v", err)
	}
	if cur.State != ticket.StateDispatched {
		t.Fatalf("dispatched: state=%q", cur.State)
	}

	// dispatched -> resolved
	cur, err = st.Transition(ctx, cur.ID, ticket.StateResolved, "wang.qx", "网线换了", false, nil)
	if err != nil {
		t.Fatalf("dispatched -> resolved: %v", err)
	}
	if cur.State != ticket.StateResolved {
		t.Fatalf("resolved: state=%q", cur.State)
	}

	// resolved -> closed
	cur, err = st.Transition(ctx, cur.ID, ticket.StateClosed, "zhao.yj", "现场复核过", false, nil)
	if err != nil {
		t.Fatalf("resolved -> closed: %v", err)
	}
	if cur.State != ticket.StateClosed {
		t.Fatalf("closed: state=%q", cur.State)
	}

	// closed -> anything: rejected
	_, errClosed := st.Transition(ctx, cur.ID, ticket.StateNew, "zhao.yj", "回退", false, nil)
	if !errors.Is(errClosed, ticket.ErrInvalidTransition) {
		t.Fatalf("closed -> new: expected ErrInvalidTransition, got %v", errClosed)
	}

	// Audit trail shape
	evs, err := st.Events(ctx, cur.ID, 50)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	// Expect 1 create + 4 transitions = 5 events, in order:
	//   "" -> new
	//   new -> triaged
	//   triaged -> dispatched
	//   dispatched -> resolved
	//   resolved -> closed
	wantSeq := []struct {
		from, to ticket.State
	}{
		{"", ticket.StateNew},
		{ticket.StateNew, ticket.StateTriaged},
		{ticket.StateTriaged, ticket.StateDispatched},
		{ticket.StateDispatched, ticket.StateResolved},
		{ticket.StateResolved, ticket.StateClosed},
	}
	if len(evs) != len(wantSeq) {
		t.Fatalf("event count: got=%d want=%d (rows=%+v)", len(evs), len(wantSeq), evs)
	}
	for i, w := range wantSeq {
		if evs[i].From != w.from || evs[i].To != w.to {
			t.Errorf("event[%d]: got=(%q -> %q) want=(%q -> %q)",
				i, evs[i].From, evs[i].To, w.from, w.to)
		}
	}
}

// TestTicket_ListByState: filter the list endpoint behaviour — the
// store layer's List(stateFilter) should return only matching rows.
func TestTicket_ListByState(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "tickets.db")
	ctx := context.Background()

	st, err := ticket.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = st.Close() }()

	// Two new, one triaged
	for _, id := range []string{"T-A", "T-B", "T-C"} {
		_, err := st.Create(ctx, ticket.Ticket{ID: id, Title: id, Subject: "register", Source: "manual"})
		if err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
	}
	if _, err := st.Transition(ctx, "T-A", ticket.StateTriaged, "zhao.yj", "", false, nil); err != nil {
		t.Fatalf("triage T-A: %v", err)
	}

	all, err := st.List(ctx, "", 100)
	if err != nil {
		t.Fatalf("list all: %v", err)
	}
	if len(all) != 3 {
		t.Errorf("list all: got=%d want=3", len(all))
	}
	triaged, err := st.List(ctx, "triaged", 100)
	if err != nil {
		t.Fatalf("list triaged: %v", err)
	}
	if len(triaged) != 1 || triaged[0].ID != "T-A" {
		t.Errorf("list triaged: got=%+v want=[T-A]", triaged)
	}
	closed, err := st.List(ctx, "closed", 100)
	if err != nil {
		t.Fatalf("list closed: %v", err)
	}
	if len(closed) != 0 {
		t.Errorf("list closed: got=%d want=0", len(closed))
	}
}

// TestTicket_DuplicateCreateFails: the (id) PRIMARY KEY must reject a
// second Create() with the same id. This protects against a detect
// engine retry producing two tickets for the same alert burst.
func TestTicket_DuplicateCreateFails(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "tickets.db")
	ctx := context.Background()
	st, err := ticket.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = st.Close() }()

	if _, err := st.Create(ctx, ticket.Ticket{ID: "T-DUP", Title: "x"}); err != nil {
		t.Fatalf("first create: %v", err)
	}
	_, err = st.Create(ctx, ticket.Ticket{ID: "T-DUP", Title: "x"})
	if err == nil {
		t.Fatalf("expected duplicate create to fail")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "unique") &&
		!strings.Contains(strings.ToLower(err.Error()), "primary") {
		t.Logf("duplicate create err (informational): %v", err)
	}
}
