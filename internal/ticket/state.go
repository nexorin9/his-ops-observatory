// Package ticket — state.go: 5-state ticket machine + legal transition table.
//
// The pool models a 手工/告警工单 (ops ticket) lifecycle. Five states
// cover the realistic ops flow without bloat:
//
//	new          — Detect engine just created the ticket; no human touched it.
//	triaged      — 值班员 has read the ticket, added note, decided on next action.
//	dispatched   — Ticket is sent to the responsible team/contractor; requires
//	               the value-point to confirm via POST /api/tickets/:id/transition
//	               with body.confirm=true to leave "triaged". P3 is folded into
//	               P1 to keep the surface compact — same flow, different SLA.
//	resolved     — The dispatched team reports fixed; value-point to verify.
//	closed       — Verified + archived. No further transition allowed.
//
// Illegal transitions are rejected with a sentinel error so the HTTP
// layer can map it to 422 Unprocessable Entity.
package ticket

import (
	"errors"
	"fmt"
)

// State is the canonical state name as stored in the tickets.state
// column. The string values are the on-the-wire contract — keep them
// stable across versions.
type State string

const (
	StateNew        State = "new"
	StateTriaged    State = "triaged"
	StateDispatched State = "dispatched"
	StateResolved   State = "resolved"
	StateClosed     State = "closed"
)

// AllStates returns the canonical state list in lifecycle order. Used
// by /api/tickets to expose the state legend to the browser and by
// tests to enumerate transitions.
func AllStates() []State {
	return []State{StateNew, StateTriaged, StateDispatched, StateResolved, StateClosed}
}

// IsValid reports whether s is a known state value.
func (s State) IsValid() bool {
	for _, v := range AllStates() {
		if s == v {
			return true
		}
	}
	return false
}

// ErrInvalidTransition is returned when a caller attempts a state
// move that is not in the legal transition table. The HTTP layer
// maps this to 422 Unprocessable Entity.
var ErrInvalidTransition = errors.New("ticket: invalid state transition")

// ErrRequiresConfirm is returned when the caller attempts to move
// a ticket into StateDispatched without body.confirm=true. The HTTP
// layer maps this to 422 with a descriptive message; the
// transition itself is otherwise legal (triaged -> dispatched).
var ErrRequiresConfirm = errors.New("ticket: dispatched requires explicit confirm=true")

// ErrUnknownState is returned when the parsed "to" value is not a
// known state name. Mapped to 400 Bad Request by the HTTP layer.
var ErrUnknownState = errors.New("ticket: unknown state")

// legalTransitions encodes the lifecycle graph. Self-transitions
// are NOT allowed (a state move must change something). A nil map
// entry means "no legal moves".
var legalTransitions = map[State]map[State]bool{
	StateNew: {
		StateTriaged: true,
		// new -> closed allowed for false-positive suppression
		StateClosed: true,
	},
	StateTriaged: {
		StateDispatched: true, // requires explicit confirm=true
		StateNew:        true, // triage rejected, kick back
		StateClosed:     true, // cancel after triage
	},
	StateDispatched: {
		StateResolved: true,
		StateTriaged:  true, // team rejected, return to triage
	},
	StateResolved: {
		StateClosed:   true,
		StateDispatched: true, // verification failed, back to dispatched
	},
	StateClosed: {
		// terminal: no legal moves
	},
}

// CanTransition reports whether moving from -> to is legal. It does
// NOT check the confirm flag — see Transition for the full contract.
func CanTransition(from, to State) bool {
	if !from.IsValid() || !to.IsValid() {
		return false
	}
	row, ok := legalTransitions[from]
	if !ok {
		return false
	}
	return row[to]
}

// Transition validates a state move and returns the canonical next
// state on success. The confirm flag is only consulted when the move
// is triaged -> dispatched; the HTTP layer reads it from the request
// body and passes it down so this package stays transport-agnostic.
func Transition(from, to State, confirm bool) (State, error) {
	if !from.IsValid() {
		return "", fmt.Errorf("%w: from=%q", ErrUnknownState, from)
	}
	if !to.IsValid() {
		return "", fmt.Errorf("%w: to=%q", ErrUnknownState, to)
	}
	if from == to {
		return "", fmt.Errorf("%w: %s -> %s (self)", ErrInvalidTransition, from, to)
	}
	if !CanTransition(from, to) {
		return "", fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, from, to)
	}
	// Special guard: dispatched must be the result of an explicit
	// value-point confirm. This is the only transition that requires
	// a second signal — it represents "I am acknowledging that the
	// ticket is being handed to the contractor / on-call team".
	if from == StateTriaged && to == StateDispatched && !confirm {
		return "", ErrRequiresConfirm
	}
	return to, nil
}
