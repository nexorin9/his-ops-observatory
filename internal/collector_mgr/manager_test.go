package collector_mgr

import (
	"bytes"
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"his-ops-observatory/internal/audit"
)

// TestPanicIsolation is the T15 white-box core: a panic in one
// collector must not take down the others. The manager writes a
// "collector-panic" audit row, marks the crashed collector as
// StatusCrashed, and leaves the remaining 3 collectors' snapshots
// at StatusRunning. The black-box version of this test lives at
// tests/collector_mgr_test.go; this one lives in the package so
// the proof command `go test ./internal/collector_mgr/...` sees
// at least one PASS line.
func TestPanicIsolation(t *testing.T) {
	var auditBuf bytes.Buffer
	auditW := audit.NewWithWriter(&auditBuf)
	mgr := New(nil, auditW)

	var entered [3]atomic.Bool
	for i := 0; i < 3; i++ {
		idx := i
		if err := mgr.Register(&CollectorFunc{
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
	if err := mgr.Register(&CollectorFunc{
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

	// Wait for all 3 healthy collectors to have entered Run
	// AND for the panic-collector audit row to land. The
	// manager has a 5s heartbeat, but the panic itself is
	// immediate, so 1.5s is comfortably enough.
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

	// Healthy collectors must be alive.
	for i := 0; i < 3; i++ {
		if !entered[i].Load() {
			t.Errorf("healthy-%d never entered Run() — manager killed it", i)
		}
	}

	// Panicker snapshot must be StatusCrashed.
	snaps := mgr.Snapshots()
	var panicSnap *Snapshot
	for i := range snaps {
		if snaps[i].Name == "panicker" {
			panicSnap = &snaps[i]
			break
		}
	}
	if panicSnap == nil {
		t.Fatalf("panicker missing from snapshots: %+v", snaps)
	}
	if panicSnap.Status != StatusCrashed {
		t.Errorf("panicker status = %q, want %q", panicSnap.Status, StatusCrashed)
	}
	if !strings.Contains(panicSnap.LastError, "panic") {
		t.Errorf("panicker LastError = %q, want it to mention 'panic'", panicSnap.LastError)
	}

	// Healthy collectors must still be StatusRunning.
	for i := 0; i < 3; i++ {
		name := "healthy-" + string(rune('a'+i))
		var got Status
		for _, s := range snaps {
			if s.Name == name {
				got = s.Status
				break
			}
		}
		if got != StatusRunning {
			t.Errorf("%s status = %q, want %q (other collectors should keep running)", name, got, StatusRunning)
		}
	}

	// Audit row must have kind/from/to/reason populated.
	got := auditBuf.String()
	if !strings.Contains(got, `"kind":"collector-panic"`) {
		t.Errorf("audit log missing 'collector-panic' row; got: %s", got)
	}
	if !strings.Contains(got, `"from":"panicker"`) {
		t.Errorf("audit row should record From=panicker; got: %s", got)
	}
	if !strings.Contains(got, `"to":"crashed"`) {
		t.Errorf("audit row should record To=crashed; got: %s", got)
	}
	if !strings.Contains(got, "intentional panic for crash-isolation test") {
		t.Errorf("audit row should quote the panic value; got: %s", got)
	}

	// Names() returns all 4 in registration order.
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

	// Stop drains the 3 healthy collectors cleanly.
	if err := mgr.Stop(2 * time.Second); err != nil {
		t.Errorf("Stop returned error: %v", err)
	}
}

// TestIncrementEventOnlyAffectsNamedCollector is the T15 white-box
// IncrementEvent contract: the named collector's EventCount5Min
// is bumped, others are untouched, and unknown names are
// ignored (no panic, no entry created).
func TestIncrementEventOnlyAffectsNamedCollector(t *testing.T) {
	mgr := New(nil, nil)
	for _, n := range []string{"alpha", "beta", "gamma"} {
		if err := mgr.Register(&CollectorFunc{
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

	mgr.IncrementEvent("alpha")
	mgr.IncrementEvent("alpha")
	mgr.IncrementEvent("alpha")
	mgr.IncrementEvent("beta")
	mgr.IncrementEvent("nope") // unknown — must not panic, must not create entry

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

// TestRegisterRejectsAfterStart is the T15 white-box refusal
// contract: register-after-start is a programming error and
// must return a non-nil error so the bug surfaces at boot.
func TestRegisterRejectsAfterStart(t *testing.T) {
	mgr := New(nil, nil)
	if err := mgr.Register(&CollectorFunc{
		N: "first",
		Fn: func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() },
	}); err != nil {
		t.Fatalf("register first: %v", err)
	}
	if _, err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer mgr.Stop(time.Second)

	err := mgr.Register(&CollectorFunc{
		N: "second",
		Fn: func(ctx context.Context) error { return nil },
	})
	if err == nil {
		t.Fatal("register-after-start returned nil, want error")
	}
	if !strings.Contains(err.Error(), "after Start") {
		t.Errorf("register-after-start err = %v, want it to mention 'after Start'", err)
	}
}
