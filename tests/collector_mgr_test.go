package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"his-ops-observatory/internal/audit"
	"his-ops-observatory/internal/collector_mgr"
)

// TestCollectorMgrPanicIsolation is the core T15 contract: a
// panic in one collector must NOT take down the others. The
// manager writes a "collector-panic" audit row, marks the
// crashed collector's snapshot as StatusCrashed, and leaves
// the remaining 3 collectors' snapshots at StatusRunning.
func TestCollectorMgrPanicIsolation(t *testing.T) {
	var auditBuf bytes.Buffer
	auditW := audit.NewWithWriter(&auditBuf)
	mgr := collector_mgr.New(nil, auditW)

	// 3 healthy collectors: each blocks on ctx.Done. The
	// "blocked" boolean is flipped on entry so the test
	// can assert that all 3 actually started before the
	// panic collector crashed.
	var entered [3]atomic.Bool
	for i := 0; i < 3; i++ {
		idx := i
		if err := mgr.Register(&collector_mgr.CollectorFunc{
			N: "healthy-" + string(rune('a'+idx)),
			Fn: func(ctx context.Context) error {
				entered[idx].Store(true)
				<-ctx.Done()
				return ctx.Err()
			},
		}); err != nil {
			t.Fatalf("register healthy-%d: %v", i, err)
		}
	}

	// 1 panic collector: panics immediately. The crash
	// isolation middleware in manager.go must recover,
	// write a "collector-panic" audit row, and the other
	// 3 collectors must keep running.
	if err := mgr.Register(&collector_mgr.CollectorFunc{
		N: "panicker",
		Fn: func(ctx context.Context) error {
			panic("intentional panic for crash-isolation test")
		},
	}); err != nil {
		t.Fatalf("register panicker: %v", err)
	}

	if _, err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}

	// Wait for the 3 healthy collectors to have entered
	// their Run() and for the panicker to have crashed.
	// The manager has a 5s heartbeat, so 1.5s is more
	// than enough for the panic to land and the audit
	// row to be written.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		allEntered := true
		for i := 0; i < 3; i++ {
			if !entered[i].Load() {
				allEntered = false
				break
			}
		}
		if allEntered && strings.Contains(auditBuf.String(), `"kind":"collector-panic"`) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// 1. The other 3 collectors' goroutines are still alive.
	for i := 0; i < 3; i++ {
		if !entered[i].Load() {
			t.Errorf("healthy-%d never entered Run() — manager killed it", i)
		}
	}

	// 2. The panicker is in the snapshot list as Crashed.
	snaps := mgr.Snapshots()
	var panicSnap *collector_mgr.Snapshot
	for i := range snaps {
		if snaps[i].Name == "panicker" {
			panicSnap = &snaps[i]
			break
		}
	}
	if panicSnap == nil {
		t.Fatalf("panicker missing from snapshots: %+v", snaps)
	}
	if panicSnap.Status != collector_mgr.StatusCrashed {
		t.Errorf("panicker status = %q, want %q", panicSnap.Status, collector_mgr.StatusCrashed)
	}
	if !strings.Contains(panicSnap.LastError, "panic") {
		t.Errorf("panicker LastError = %q, want it to mention 'panic'", panicSnap.LastError)
	}

	// 3. The 3 healthy collectors are StatusRunning.
	for i := 0; i < 3; i++ {
		name := "healthy-" + string(rune('a'+i))
		var got collector_mgr.Status
		for _, s := range snaps {
			if s.Name == name {
				got = s.Status
				break
			}
		}
		if got != collector_mgr.StatusRunning {
			t.Errorf("%s status = %q, want %q (other collectors should keep running)", name, got, collector_mgr.StatusRunning)
		}
	}

	// 4. A "collector-panic" audit row was written with
	//    the panicker's name in the From field and a
	//    reason that quotes the panic value.
	if !strings.Contains(auditBuf.String(), `"kind":"collector-panic"`) {
		t.Errorf("audit log missing 'collector-panic' row; got: %s", auditBuf.String())
	}
	if !strings.Contains(auditBuf.String(), `"from":"panicker"`) {
		t.Errorf("audit row should record From=panicker; got: %s", auditBuf.String())
	}
	if !strings.Contains(auditBuf.String(), `"to":"crashed"`) {
		t.Errorf("audit row should record To=crashed; got: %s", auditBuf.String())
	}
	if !strings.Contains(auditBuf.String(), "intentional panic for crash-isolation test") {
		t.Errorf("audit row should quote the panic value; got: %s", auditBuf.String())
	}

	// 5. Names() returns all 4 in registration order.
	names := mgr.Names()
	want := []string{"healthy-a", "healthy-b", "healthy-c", "panicker"}
	if len(names) != len(want) {
		t.Errorf("Names() len = %d, want %d (got %v)", len(names), len(want), names)
	} else {
		for i, w := range want {
			if names[i] != w {
				t.Errorf("Names()[%d] = %q, want %q", i, names[i], w)
			}
		}
	}

	// 6. Stop drains the 3 healthy collectors cleanly.
	if err := mgr.Stop(2 * time.Second); err != nil {
		t.Errorf("Stop returned error: %v", err)
	}
}

// TestCollectorMgrIncrementEvent verifies the heartbeat counter
// contract: IncrementEvent bumps EventCount5Min for the named
// collector only, leaves the rest untouched, and the call is
// safe on a non-existent name (no panic).
func TestCollectorMgrIncrementEvent(t *testing.T) {
	mgr := collector_mgr.New(nil, nil)
	for _, n := range []string{"alpha", "beta", "gamma"} {
		if err := mgr.Register(&collector_mgr.CollectorFunc{
			N: n,
			Fn: func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() },
		}); err != nil {
			t.Fatalf("register %s: %v", n, err)
		}
	}
	if _, err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer mgr.Stop(time.Second)

	// Bump alpha 3 times, beta 1 time, leave gamma alone.
	mgr.IncrementEvent("alpha")
	mgr.IncrementEvent("alpha")
	mgr.IncrementEvent("alpha")
	mgr.IncrementEvent("beta")
	// Unknown name — must not panic, must not create an entry.
	mgr.IncrementEvent("nope")

	got := map[string]int64{}
	for _, s := range mgr.Snapshots() {
		got[s.Name] = s.EventCount5Min
	}
	if got["alpha"] != 3 {
		t.Errorf("alpha EventCount5Min = %d, want 3", got["alpha"])
	}
	if got["beta"] != 1 {
		t.Errorf("beta EventCount5Min = %d, want 1", got["beta"])
	}
	if got["gamma"] != 0 {
		t.Errorf("gamma EventCount5Min = %d, want 0", got["gamma"])
	}
}

// TestCollectorMgrHealthJSON verifies the JSON shape of the
// /api/collectors/health response. The route is mounted in
// main.go; the test stands up a tiny mux that wires the same
// Manager.Snapshots() payload through a JSON encoder.
func TestCollectorMgrHealthJSON(t *testing.T) {
	mgr := collector_mgr.New(nil, nil)
	for _, n := range []string{"hissql", "syslog", "snmp", "webhook"} {
		if err := mgr.Register(&collector_mgr.CollectorFunc{
			N: n,
			Fn: func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() },
		}); err != nil {
			t.Fatalf("register %s: %v", n, err)
		}
	}
	if _, err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer mgr.Stop(time.Second)

	// Bump a couple so the response carries non-zero counts.
	mgr.IncrementEvent("hissql")
	mgr.IncrementEvent("webhook")

	mux := http.NewServeMux()
	mux.HandleFunc("/api/collectors/health", func(w http.ResponseWriter, r *http.Request) {
		snaps := mgr.Snapshots()
		out := struct {
			CollectedAtMs int64                    `json:"collected_at_ms"`
			Collectors    []collector_mgr.Snapshot `json:"collectors"`
		}{
			CollectedAtMs: time.Now().UnixMilli(),
			Collectors:    snaps,
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(out)
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/api/collectors/health")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var body struct {
		CollectedAtMs int64                    `json:"collected_at_ms"`
		Collectors    []collector_mgr.Snapshot `json:"collectors"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.CollectedAtMs == 0 {
		t.Error("collected_at_ms is zero")
	}
	if len(body.Collectors) != 4 {
		t.Fatalf("collectors len = %d, want 4", len(body.Collectors))
	}
	// Verify per-collector fields are present and the 2
	// bumped collectors carry non-zero EventCount5Min.
	for _, c := range body.Collectors {
		if c.Name == "" {
			t.Error("snapshot has empty name")
		}
		if c.StartedAtMs == 0 {
			t.Errorf("%s started_at_ms is zero", c.Name)
		}
	}
	byName := map[string]collector_mgr.Snapshot{}
	for _, c := range body.Collectors {
		byName[c.Name] = c
	}
	if byName["hissql"].EventCount5Min != 1 {
		t.Errorf("hissql event_count_5min = %d, want 1", byName["hissql"].EventCount5Min)
	}
	if byName["webhook"].EventCount5Min != 1 {
		t.Errorf("webhook event_count_5min = %d, want 1", byName["webhook"].EventCount5Min)
	}
	if byName["syslog"].EventCount5Min != 0 {
		t.Errorf("syslog event_count_5min = %d, want 0", byName["syslog"].EventCount5Min)
	}
	if byName["snmp"].EventCount5Min != 0 {
		t.Errorf("snmp event_count_5min = %d, want 0", byName["snmp"].EventCount5Min)
	}
}

// TestCollectorMgrDrainTimeout verifies that a collector which
// ignores ctx.Done() causes mgr.Stop to time out and return
// the documented error, so the process can choose to exit
// instead of hanging forever.
func TestCollectorMgrDrainTimeout(t *testing.T) {
	mgr := collector_mgr.New(nil, nil)
	if err := mgr.Register(&collector_mgr.CollectorFunc{
		N: "stuck",
		Fn: func(ctx context.Context) error {
			// Deliberately ignore ctx; emulate a stuck
			// goroutine (e.g. a tight native call that
			// cannot be interrupted). Real life equivalent:
			// a syscall that doesn't honor ctx.
			time.Sleep(5 * time.Second)
			return nil
		},
	}); err != nil {
		t.Fatalf("register: %v", err)
	}
	if _, err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	// Give the goroutine a moment to actually start.
	time.Sleep(50 * time.Millisecond)

	// Drain with a 200ms budget — far less than the 5s sleep.
	err := mgr.Stop(200 * time.Millisecond)
	if err == nil {
		t.Error("Stop returned nil, want a drain-timeout error")
	}
	if err != nil && !strings.Contains(err.Error(), "drain timeout") {
		t.Errorf("Stop err = %v, want it to mention 'drain timeout'", err)
	}
}

// TestCollectorMgrRefusesRegisterAfterStart ensures the manager
// is not silently appending new collectors to a running instance
// — register-after-start is a programming error and must return
// an error so the bug surfaces at boot, not at the next
// /api/collectors/health request.
func TestCollectorMgrRefusesRegisterAfterStart(t *testing.T) {
	mgr := collector_mgr.New(nil, nil)
	if err := mgr.Register(&collector_mgr.CollectorFunc{
		N: "first",
		Fn: func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() },
	}); err != nil {
		t.Fatalf("register first: %v", err)
	}
	if _, err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer mgr.Stop(time.Second)

	err := mgr.Register(&collector_mgr.CollectorFunc{
		N: "second",
		Fn: func(ctx context.Context) error { return nil },
	})
	if err == nil {
		t.Error("register-after-start returned nil, want error")
	}
	if err != nil && !strings.Contains(err.Error(), "after Start") {
		t.Errorf("register-after-start err = %v, want it to mention 'after Start'", err)
	}
}

// helper to keep linter happy if errors.Is ever moves.
var _ = errors.Is
