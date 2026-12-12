// Package bootstrap owns the 4-stage readiness probe that the
// main entry point runs before it opens the public HTTP listener.
//
// The 4 stages are run IN ORDER, with a per-stage timeout (default
// 10s). The first failing stage records its name + reason in
// Probe.Snapshot and Run() returns the error. The caller — main.go
// — is expected to exit with code 1 in that case so a misconfigured
// deployment does not silently start a half-working service.
//
// Stages (T16 spec):
//
//	1. ConfigLoaded      — config.Load() returned without error AND
//	                       at least one input source is configured.
//	2. DBReady           — the events store can answer a trivial
//	                       Count() query inside the budget.
//	3. CollectorsStarted — every collector's Snapshot.Status is
//	                       StatusRunning (not Stopped / Degraded /
//	                       Crashed).
//	4. UIServed          — the on-disk web/ directory contains an
//	                       index.html (the dashboard source).
//
// Why 4 stages instead of a single "all good" boolean: each stage
// maps to a distinct on-call failure mode (config drift, DB lock,
// collector crash loop, missing static assets) and the /readyz JSON
// payload surfaces them separately so dashboards can alert on the
// specific stage that is down.
package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// Phase is the name of one readiness stage. The four constants are
// the only values the probe will ever report; an empty string means
// "not run yet". Tests that synthesize a failing probe must use
// these exact constants so /readyz JSON is stable across versions.
type Phase string

const (
	PhaseConfigLoaded     Phase = "ConfigLoaded"
	PhaseDBReady          Phase = "DBReady"
	PhaseCollectorsStarted Phase = "CollectorsStarted"
	PhaseUIServed         Phase = "UIServed"
)

// AllPhases returns the canonical ordering of the 4 phases. The
// ordering matches the run sequence: a phase only starts once the
// previous one has either succeeded or been reported as failed.
func AllPhases() []Phase {
	return []Phase{
		PhaseConfigLoaded,
		PhaseDBReady,
		PhaseCollectorsStarted,
		PhaseUIServed,
	}
}

// State captures the outcome of one phase. Done and Failed are
// mutually exclusive; a phase is either still pending (both false),
// succeeded (Done=true), or failed (Failed=true). TsMs is unix-ms
// recorded when the terminal transition happened. Msg is the
// human-readable reason on failure or a short tag on success
// (e.g. "store ready, 0 events"). Empty Msg on a successful phase
// is fine — handlers just skip it.
type State struct {
	Done   bool   `json:"done"`
	Failed bool   `json:"failed"`
	Msg    string `json:"msg,omitempty"`
	TsMs   int64  `json:"ts_ms"`
}

// Probe holds the rolling state of all 4 phases. Safe for concurrent
// reads (from /readyz handlers) and one writer at a time (the Run
// orchestrator). The lock is the standard sync.RWMutex pattern;
// reads via Snapshot are common (every /readyz hit), writes only
// happen during boot.
type Probe struct {
	mu     sync.RWMutex
	states map[Phase]State
	// startedAtMs / finishedAtMs are only set once Run completes.
	// They let /readyz report a deterministic "ready in Xms" so an
	// operator can see if the last cold start was abnormally slow.
	startedAtMs  int64
	finishedAtMs int64
}

// New returns a fresh Probe with every phase in the pending state.
// Callers are expected to call Run() once during boot; the same
// instance is then handed to the /readyz handler so the HTTP side
// can report the cached result without re-running the checks.
func New() *Probe {
	p := &Probe{states: make(map[Phase]State, 4)}
	for _, ph := range AllPhases() {
		p.states[ph] = State{}
	}
	return p
}

// Snapshot returns a sorted copy of the per-phase states. The order
// matches AllPhases() (ConfigLoaded → DBReady → CollectorsStarted →
// UIServed) so the JSON payload is stable and greppable. The copy
// is intentional: handlers must not hold the probe's lock while
// encoding JSON, and Run() must be free to advance state.
func (p *Probe) Snapshot() []PhaseState {
	all := AllPhases()
	out := make([]PhaseState, 0, len(all))
	p.mu.RLock()
	defer p.mu.RUnlock()
	for _, ph := range all {
		s, ok := p.states[ph]
		if !ok {
			s = State{}
		}
		out = append(out, PhaseState{Phase: ph, State: s})
	}
	return out
}

// PhaseState is the (phase, state) pair exposed in /readyz JSON.
// We return this rather than a raw map so the JSON encoder produces
// a stable, ordered array of objects — `jq '.phases[].phase'` works
// without `to_entries | sort_by(.key)`.
type PhaseState struct {
	Phase Phase `json:"phase"`
	State State `json:"state"`
}

// AllOK returns true iff every phase is Done (Failed=false and
// Done=true). Pending phases return false. The function is a
// convenience for the /readyz handler — the per-phase loop in
// Snapshot is the source of truth.
func (p *Probe) AllOK() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	for _, ph := range AllPhases() {
		s := p.states[ph]
		if !s.Done || s.Failed {
			return false
		}
	}
	return true
}

// ReadyDurationMs returns the wall time spent in Run(), or 0 if
// Run has not completed yet. Used by main.go's "ready in Xms" log
// line; a value of 0 is suppressed.
func (p *Probe) ReadyDurationMs() int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.startedAtMs == 0 || p.finishedAtMs == 0 {
		return 0
	}
	return p.finishedAtMs - p.startedAtMs
}

// markDone records a successful phase transition.
func (p *Probe) markDone(ph Phase, msg string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.states[ph] = State{Done: true, TsMs: time.Now().UnixMilli(), Msg: msg}
}

// markFailed records a failed phase transition and freezes the
// probe — subsequent phases remain pending and Run() will not
// invoke their checks.
func (p *Probe) markFailed(ph Phase, msg string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.states[ph] = State{Failed: true, TsMs: time.Now().UnixMilli(), Msg: msg}
}

// Check is one phase's readiness predicate. The contract:
//
//   - Must return nil for "ready".
//   - Must return a non-nil error to fail the phase; the error
//     string is recorded in State.Msg and shown in /readyz JSON.
//   - Must respect ctx.Done() — the per-stage timeout cancels via
//     ctx, so a hung check (e.g. a DB lock that never returns)
//     surfaces as context.DeadlineExceeded instead of blocking
//     the boot indefinitely.
//   - Must be safe to call once during boot. The probe is
//     single-use: re-running is undefined.
type Check func(ctx context.Context) error

// DefaultStageTimeout caps how long any one phase may take. 10s is
// generous for a local SQLite ping but short enough that a wedged
// stage fails the boot before a 30s systemd watchdog pulls the
// plug. Per-stage overrides are accepted via RunOptions if a future
// stage needs a different budget.
const DefaultStageTimeout = 10 * time.Second

// RunOptions tweaks the per-stage timeout. Empty (zero-value) keeps
// DefaultStageTimeout.
type RunOptions struct {
	StageTimeout time.Duration
}

// Run executes the 4 phases in order. Each phase runs in its own
// derived context with the stage timeout applied. On success Run
// returns nil; on the first failing phase it returns the wrapped
// error and stops invoking later phases. The probe state is
// authoritative even on failure — callers may inspect Snapshot()
// to see which stage failed and why.
func (p *Probe) Run(parent context.Context, checks map[Phase]Check, opts RunOptions) error {
	if parent == nil {
		parent = context.Background()
	}
	timeout := opts.StageTimeout
	if timeout <= 0 {
		timeout = DefaultStageTimeout
	}

	p.mu.Lock()
	p.startedAtMs = time.Now().UnixMilli()
	p.mu.Unlock()

	for _, ph := range AllPhases() {
		check, ok := checks[ph]
		if !ok {
			// A missing check is a programming error, not a runtime
			// condition — surface it loudly so /readyz never lies.
			p.markFailed(ph, "no check registered for phase")
			return fmt.Errorf("bootstrap: phase %s: no check registered", ph)
		}
		ctx, cancel := context.WithTimeout(parent, timeout)
		err := func() (e error) {
			// Recover from a panicking check so a buggy phase does
			// not take the whole boot sequence down with a stack
			// trace. We use a NAMED return so the deferred recover
			// can set e to a non-nil error — otherwise the closure
			// would return the zero-value (nil), and the outer
			// markDone would silently overwrite the markFailed we
			// just recorded.
			defer func() {
				if r := recover(); r != nil {
					e = fmt.Errorf("panic: %v", r)
				}
			}()
			return check(ctx)
		}()
		cancel()
		if err != nil {
			// Distinguish timeout from a real error so /readyz can
			// show "timed out after 10s" vs "DSN invalid".
			msg := err.Error()
			if errors.Is(err, context.DeadlineExceeded) {
				msg = fmt.Sprintf("timed out after %s", timeout)
			}
			p.markFailed(ph, msg)
			p.mu.Lock()
			p.finishedAtMs = time.Now().UnixMilli()
			p.mu.Unlock()
			return fmt.Errorf("bootstrap: phase %s: %w", ph, err)
		}
		p.markDone(ph, "ok")
	}

	p.mu.Lock()
	p.finishedAtMs = time.Now().UnixMilli()
	p.mu.Unlock()
	return nil
}

// SortedPhases is a helper for callers that want to iterate phases
// in canonical order without re-computing the slice. Equivalent to
// AllPhases() but kept here so the snapshot encoder does not need
// to import the constant list.
func SortedPhases() []Phase { return AllPhases() }

// SortByPhase reorders a []PhaseState into canonical order. Mostly
// used by tests that build snapshots by hand.
func SortByPhase(in []PhaseState) {
	sort.Slice(in, func(i, j int) bool {
		ri := phaseRank(in[i].Phase)
		rj := phaseRank(in[j].Phase)
		return ri < rj
	})
}

func phaseRank(p Phase) int {
	for i, ph := range AllPhases() {
		if ph == p {
			return i
		}
	}
	return len(AllPhases())
}
