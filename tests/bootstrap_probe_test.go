package tests

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"his-ops-observatory/internal/bootstrap"
)

// All four checks pass — Run() must return nil and AllOK() must be
// true. This is the happy path: a fresh boot on a correctly wired
// machine.
func TestBootstrap_AllOK(t *testing.T) {
	probe := bootstrap.New()
	checks := map[bootstrap.Phase]bootstrap.Check{
		bootstrap.PhaseConfigLoaded:      func(_ context.Context) error { return nil },
		bootstrap.PhaseDBReady:           func(_ context.Context) error { return nil },
		bootstrap.PhaseCollectorsStarted: func(_ context.Context) error { return nil },
		bootstrap.PhaseUIServed:          func(_ context.Context) error { return nil },
	}
	if err := probe.Run(context.Background(), checks, bootstrap.RunOptions{}); err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
	if !probe.AllOK() {
		t.Fatalf("expected AllOK()=true, got false; snapshot=%+v", probe.Snapshot())
	}
	// Every phase must be marked Done and not Failed.
	for _, ps := range probe.Snapshot() {
		if !ps.State.Done || ps.State.Failed {
			t.Errorf("phase %q: expected Done+!Failed, got %+v", ps.Phase, ps.State)
		}
	}
}

// ConfigLoaded check returns an error. Run() must return a non-nil
// error mentioning "ConfigLoaded", and the snapshot must record the
// failure. Subsequent phases (DBReady, CollectorsStarted, UIServed)
// must remain in the pending state because Run() bails on the first
// failure.
func TestBootstrap_ConfigMissing(t *testing.T) {
	probe := bootstrap.New()
	called := map[bootstrap.Phase]bool{}
	checks := map[bootstrap.Phase]bootstrap.Check{
		bootstrap.PhaseConfigLoaded: func(_ context.Context) error {
			called[bootstrap.PhaseConfigLoaded] = true
			return errors.New("HISOPS_DSN missing")
		},
		bootstrap.PhaseDBReady: func(_ context.Context) error {
			called[bootstrap.PhaseDBReady] = true
			return nil
		},
		bootstrap.PhaseCollectorsStarted: func(_ context.Context) error {
			called[bootstrap.PhaseCollectorsStarted] = true
			return nil
		},
		bootstrap.PhaseUIServed: func(_ context.Context) error {
			called[bootstrap.PhaseUIServed] = true
			return nil
		},
	}
	err := probe.Run(context.Background(), checks, bootstrap.RunOptions{})
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if !strings.Contains(err.Error(), "ConfigLoaded") {
		t.Errorf("error should mention ConfigLoaded: %v", err)
	}
	if called[bootstrap.PhaseConfigLoaded] != true {
		t.Errorf("ConfigLoaded check was not invoked")
	}
	if called[bootstrap.PhaseDBReady] {
		t.Errorf("DBReady must not be invoked after ConfigLoaded failure")
	}
	if called[bootstrap.PhaseCollectorsStarted] {
		t.Errorf("CollectorsStarted must not be invoked after ConfigLoaded failure")
	}
	if called[bootstrap.PhaseUIServed] {
		t.Errorf("UIServed must not be invoked after ConfigLoaded failure")
	}
	if probe.AllOK() {
		t.Errorf("AllOK() must be false after a failure")
	}
	// ConfigLoaded is Failed, the rest are pending (Done=false, Failed=false).
	for _, ps := range probe.Snapshot() {
		switch ps.Phase {
		case bootstrap.PhaseConfigLoaded:
			if !ps.State.Failed {
				t.Errorf("ConfigLoaded must be Failed=true; got %+v", ps.State)
			}
		default:
			if ps.State.Done || ps.State.Failed {
				t.Errorf("phase %q must be pending; got %+v", ps.Phase, ps.State)
			}
		}
	}
}

// DBReady check returns an error after ConfigLoaded passes. Run()
// must surface the DBReady error and stop before CollectorsStarted.
func TestBootstrap_DBWriteFail(t *testing.T) {
	probe := bootstrap.New()
	dbCalled := false
	collCalled := false
	checks := map[bootstrap.Phase]bootstrap.Check{
		bootstrap.PhaseConfigLoaded:      func(_ context.Context) error { return nil },
		bootstrap.PhaseDBReady:           func(_ context.Context) error { dbCalled = true; return errors.New("disk full") },
		bootstrap.PhaseCollectorsStarted: func(_ context.Context) error { collCalled = true; return nil },
		bootstrap.PhaseUIServed:          func(_ context.Context) error { return nil },
	}
	err := probe.Run(context.Background(), checks, bootstrap.RunOptions{})
	if err == nil || !strings.Contains(err.Error(), "DBReady") {
		t.Fatalf("expected DBReady error, got %v", err)
	}
	if !dbCalled {
		t.Errorf("DBReady check was not invoked")
	}
	if collCalled {
		t.Errorf("CollectorsStarted must not be invoked after DBReady failure")
	}
	// ConfigLoaded must be Done, DBReady must be Failed, the rest pending.
	for _, ps := range probe.Snapshot() {
		switch ps.Phase {
		case bootstrap.PhaseConfigLoaded:
			if !ps.State.Done || ps.State.Failed {
				t.Errorf("ConfigLoaded expected Done+!Failed; got %+v", ps.State)
			}
		case bootstrap.PhaseDBReady:
			if !ps.State.Failed {
				t.Errorf("DBReady expected Failed=true; got %+v", ps.State)
			}
		default:
			if ps.State.Done || ps.State.Failed {
				t.Errorf("phase %q expected pending; got %+v", ps.Phase, ps.State)
			}
		}
	}
}

// CollectorsStarted check fails. The previous two phases (ConfigLoaded
// and DBReady) must already be Done, and UIServed must remain
// pending.
func TestBootstrap_CollectorStartFail(t *testing.T) {
	probe := bootstrap.New()
	checks := map[bootstrap.Phase]bootstrap.Check{
		bootstrap.PhaseConfigLoaded:      func(_ context.Context) error { return nil },
		bootstrap.PhaseDBReady:           func(_ context.Context) error { return nil },
		bootstrap.PhaseCollectorsStarted: func(_ context.Context) error { return errors.New("hissql exited") },
		bootstrap.PhaseUIServed:          func(_ context.Context) error { return nil },
	}
	err := probe.Run(context.Background(), checks, bootstrap.RunOptions{})
	if err == nil || !strings.Contains(err.Error(), "CollectorsStarted") {
		t.Fatalf("expected CollectorsStarted error, got %v", err)
	}
	for _, ps := range probe.Snapshot() {
		switch ps.Phase {
		case bootstrap.PhaseConfigLoaded, bootstrap.PhaseDBReady:
			if !ps.State.Done || ps.State.Failed {
				t.Errorf("phase %q expected Done+!Failed; got %+v", ps.Phase, ps.State)
			}
		case bootstrap.PhaseCollectorsStarted:
			if !ps.State.Failed {
				t.Errorf("CollectorsStarted expected Failed=true; got %+v", ps.State)
			}
		case bootstrap.PhaseUIServed:
			if ps.State.Done || ps.State.Failed {
				t.Errorf("UIServed expected pending; got %+v", ps.State)
			}
		}
	}
}

// A check that never returns must be aborted by the per-stage
// timeout. We set a custom 50ms timeout so the test runs fast.
func TestBootstrap_Timeout(t *testing.T) {
	probe := bootstrap.New()
	checks := map[bootstrap.Phase]bootstrap.Check{
		bootstrap.PhaseConfigLoaded:      func(_ context.Context) error { return nil },
		bootstrap.PhaseDBReady:           func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() },
		bootstrap.PhaseCollectorsStarted: func(_ context.Context) error { return nil },
		bootstrap.PhaseUIServed:          func(_ context.Context) error { return nil },
	}
	start := time.Now()
	err := probe.Run(context.Background(), checks, bootstrap.RunOptions{StageTimeout: 50 * time.Millisecond})
	elapsed := time.Since(start)
	if err == nil {
		t.Fatalf("expected timeout error, got nil")
	}
	if !strings.Contains(err.Error(), "DBReady") {
		t.Errorf("error should mention DBReady: %v", err)
	}
	if elapsed > 2*time.Second {
		t.Errorf("timeout took too long: %s (expected ~50ms)", elapsed)
	}
	// The recorded Msg on the failed phase must be the human
	// "timed out after 50ms" string so dashboards can render it.
	for _, ps := range probe.Snapshot() {
		if ps.Phase == bootstrap.PhaseDBReady {
			if !strings.Contains(ps.State.Msg, "timed out") {
				t.Errorf("DBReady Msg should mention 'timed out'; got %q", ps.State.Msg)
			}
		}
	}
}

// ReadyzHandler returns 200 + {"ready": true, ...} when every phase
// passed. The body must be valid JSON with the expected shape so a
// kube probe or jq one-liner can consume it.
func TestBootstrap_ReadyzAllOK(t *testing.T) {
	probe := bootstrap.New()
	checks := map[bootstrap.Phase]bootstrap.Check{
		bootstrap.PhaseConfigLoaded:      func(_ context.Context) error { return nil },
		bootstrap.PhaseDBReady:           func(_ context.Context) error { return nil },
		bootstrap.PhaseCollectorsStarted: func(_ context.Context) error { return nil },
		bootstrap.PhaseUIServed:          func(_ context.Context) error { return nil },
	}
	if err := probe.Run(context.Background(), checks, bootstrap.RunOptions{}); err != nil {
		t.Fatalf("setup: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	bootstrap.ReadyzHandler(probe).ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d (body=%s)", rec.Code, rec.Body.String())
	}
	ct := rec.Header().Get("Content-Type")
	if !strings.HasPrefix(ct, "application/json") {
		t.Errorf("expected JSON content type, got %q", ct)
	}
	var body map[string]interface{}
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatalf("decode JSON: %v", err)
	}
	if ready, _ := body["ready"].(bool); !ready {
		t.Errorf("expected ready=true; got %v", body["ready"])
	}
	phases, _ := body["phases"].([]interface{})
	if len(phases) != 4 {
		t.Errorf("expected 4 phases, got %d", len(phases))
	}
	// Order must be canonical: ConfigLoaded first, UIServed last.
	want := []string{"ConfigLoaded", "DBReady", "CollectorsStarted", "UIServed"}
	for i, p := range phases {
		m, _ := p.(map[string]interface{})
		got, _ := m["phase"].(string)
		if got != want[i] {
			t.Errorf("phase[%d] = %q, want %q", i, got, want[i])
		}
	}
}

// ReadyzHandler returns 503 + {"ready": false, ...} when at least
// one phase failed. The body must still be valid JSON so the failure
// mode is visible without re-running with curl -v.
func TestBootstrap_ReadyzPartialFail(t *testing.T) {
	probe := bootstrap.New()
	// Synthesize a failing ConfigLoaded without running the orchestrator.
	checks := map[bootstrap.Phase]bootstrap.Check{
		bootstrap.PhaseConfigLoaded:      func(_ context.Context) error { return nil },
		bootstrap.PhaseDBReady:           func(_ context.Context) error { return errors.New("disk full") },
		bootstrap.PhaseCollectorsStarted: func(_ context.Context) error { return nil },
		bootstrap.PhaseUIServed:          func(_ context.Context) error { return nil },
	}
	if err := probe.Run(context.Background(), checks, bootstrap.RunOptions{}); err == nil {
		t.Fatalf("setup: expected failure")
	}
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	bootstrap.ReadyzHandler(probe).ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d (body=%s)", rec.Code, rec.Body.String())
	}
	var body map[string]interface{}
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatalf("decode JSON: %v", err)
	}
	if ready, _ := body["ready"].(bool); ready {
		t.Errorf("expected ready=false; got %v", body["ready"])
	}
	phases, _ := body["phases"].([]interface{})
	dbFound := false
	for _, p := range phases {
		m, _ := p.(map[string]interface{})
		if m["phase"] == "DBReady" {
			state, _ := m["state"].(map[string]interface{})
			if failed, _ := state["failed"].(bool); !failed {
				t.Errorf("DBReady state.failed should be true; got %v", state)
			}
			if msg, _ := state["msg"].(string); !strings.Contains(msg, "disk full") {
				t.Errorf("DBReady state.msg should contain 'disk full'; got %q", msg)
			}
			dbFound = true
		}
	}
	if !dbFound {
		t.Errorf("DBReady phase missing from response")
	}
}

// HEAD request must return the same status code as GET but no body.
// The Content-Length / body behavior is undefined for HEAD, so we
// only assert the status.
func TestBootstrap_ReadyzHEAD(t *testing.T) {
	probe := bootstrap.New()
	checks := map[bootstrap.Phase]bootstrap.Check{
		bootstrap.PhaseConfigLoaded:      func(_ context.Context) error { return nil },
		bootstrap.PhaseDBReady:           func(_ context.Context) error { return nil },
		bootstrap.PhaseCollectorsStarted: func(_ context.Context) error { return nil },
		bootstrap.PhaseUIServed:          func(_ context.Context) error { return nil },
	}
	if err := probe.Run(context.Background(), checks, bootstrap.RunOptions{}); err != nil {
		t.Fatalf("setup: %v", err)
	}
	req := httptest.NewRequest(http.MethodHead, "/readyz", nil)
	rec := httptest.NewRecorder()
	bootstrap.ReadyzHandler(probe).ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("HEAD expected 200, got %d", rec.Code)
	}
}

// POST must be rejected with 405 and an Allow header. Without this
// guard, a careless client could mutate probe state via a JSON body
// (not that the handler reads it — but the API contract is GET/HEAD
// only, and a 405 is a clear signal to the caller).
func TestBootstrap_ReadyzMethodNotAllowed(t *testing.T) {
	probe := bootstrap.New()
	req := httptest.NewRequest(http.MethodPost, "/readyz", strings.NewReader("{}"))
	rec := httptest.NewRecorder()
	bootstrap.ReadyzHandler(probe).ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}
	if allow := rec.Header().Get("Allow"); allow == "" {
		t.Errorf("expected Allow header on 405")
	}
}

// LivezHandler always returns 200 + "alive\n", regardless of probe
// state. This is the contract that lets a half-boot service stay
// alive in kubelet's eyes while /readyz stays 503 — a "live" pod
// that is "not ready" is still better than a pod that gets killed
// mid-boot.
func TestBootstrap_LivezHandler(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/livez", nil)
	rec := httptest.NewRecorder()
	bootstrap.LivezHandler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "alive") {
		t.Errorf("expected 'alive' in body, got %q", body)
	}
}

// Snapshot returns phases in canonical order regardless of the order
// the check map was built. The HTTP handler depends on this for its
// stable JSON shape.
func TestBootstrap_SnapshotOrder(t *testing.T) {
	probe := bootstrap.New()
	// Build the map in REVERSE canonical order to exercise the
	// sorted-copy logic in Snapshot.
	checks := map[bootstrap.Phase]bootstrap.Check{
		bootstrap.PhaseUIServed:          func(_ context.Context) error { return nil },
		bootstrap.PhaseCollectorsStarted: func(_ context.Context) error { return nil },
		bootstrap.PhaseDBReady:           func(_ context.Context) error { return nil },
		bootstrap.PhaseConfigLoaded:      func(_ context.Context) error { return nil },
	}
	if err := probe.Run(context.Background(), checks, bootstrap.RunOptions{}); err != nil {
		t.Fatalf("run: %v", err)
	}
	got := probe.Snapshot()
	want := []bootstrap.Phase{
		bootstrap.PhaseConfigLoaded,
		bootstrap.PhaseDBReady,
		bootstrap.PhaseCollectorsStarted,
		bootstrap.PhaseUIServed,
	}
	for i, p := range got {
		if p.Phase != want[i] {
			t.Errorf("snapshot[%d] = %q, want %q", i, p.Phase, want[i])
		}
	}
}

// A panicking check must be recovered, the phase marked Failed with
// the panic message, and the boot sequence must NOT propagate the
// panic to the caller's goroutine. This is the only defense against
// a misbehaving 3rd-party collector's Run() that panics on bad input.
func TestBootstrap_PanicRecovered(t *testing.T) {
	probe := bootstrap.New()
	checks := map[bootstrap.Phase]bootstrap.Check{
		bootstrap.PhaseConfigLoaded: func(_ context.Context) error { return nil },
		bootstrap.PhaseDBReady:      func(_ context.Context) error { return nil },
		bootstrap.PhaseCollectorsStarted: func(_ context.Context) error {
			panic("hissql: nil pointer deref")
		},
		bootstrap.PhaseUIServed: func(_ context.Context) error { return nil },
	}
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("probe.Run must not propagate panics; got %v", r)
		}
	}()
	err := probe.Run(context.Background(), checks, bootstrap.RunOptions{})
	if err == nil {
		t.Fatalf("expected error from panicking check")
	}
	for _, ps := range probe.Snapshot() {
		if ps.Phase == bootstrap.PhaseCollectorsStarted {
			if !ps.State.Failed {
				t.Errorf("CollectorsStarted must be Failed after panic; got %+v", ps.State)
			}
			if !strings.Contains(ps.State.Msg, "panic") {
				t.Errorf("Msg should mention 'panic'; got %q", ps.State.Msg)
			}
		}
	}
}

// Missing check for a registered phase is a programming error. The
// probe must record the failure and return an error.
func TestBootstrap_MissingCheck(t *testing.T) {
	probe := bootstrap.New()
	checks := map[bootstrap.Phase]bootstrap.Check{
		bootstrap.PhaseConfigLoaded: func(_ context.Context) error { return nil },
		// DBReady, CollectorsStarted, UIServed are deliberately omitted.
	}
	err := probe.Run(context.Background(), checks, bootstrap.RunOptions{})
	if err == nil {
		t.Fatalf("expected error for missing check")
	}
	if !strings.Contains(err.Error(), "DBReady") {
		t.Errorf("error should mention the first missing phase; got %v", err)
	}
	for _, ps := range probe.Snapshot() {
		if ps.Phase == bootstrap.PhaseDBReady {
			if !ps.State.Failed {
				t.Errorf("DBReady must be Failed; got %+v", ps.State)
			}
			if !strings.Contains(ps.State.Msg, "no check registered") {
				t.Errorf("Msg should mention 'no check registered'; got %q", ps.State.Msg)
			}
		}
	}
}

// ReadyDurationMs returns 0 before Run completes, and a positive
// value after. This is the value main.go logs as "ready_in_ms".
func TestBootstrap_ReadyDurationMs(t *testing.T) {
	probe := bootstrap.New()
	if d := probe.ReadyDurationMs(); d != 0 {
		t.Errorf("ReadyDurationMs before Run = %d, want 0", d)
	}
	checks := map[bootstrap.Phase]bootstrap.Check{
		bootstrap.PhaseConfigLoaded:      func(_ context.Context) error { return nil },
		bootstrap.PhaseDBReady:           func(_ context.Context) error { return nil },
		bootstrap.PhaseCollectorsStarted: func(_ context.Context) error { return nil },
		bootstrap.PhaseUIServed:          func(_ context.Context) error { time.Sleep(10 * time.Millisecond); return nil },
	}
	if err := probe.Run(context.Background(), checks, bootstrap.RunOptions{}); err != nil {
		t.Fatalf("run: %v", err)
	}
	if d := probe.ReadyDurationMs(); d <= 0 {
		t.Errorf("ReadyDurationMs after Run = %d, want > 0", d)
	}
}
