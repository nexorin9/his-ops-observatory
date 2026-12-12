// Package tests — integration_main_path_test.go: end-to-end smoke for
// the T3 main path. Wires the hissql collector with a mock DSN into
// a fresh SQLite store, runs two ticks, then asserts the events table
// holds the expected source + biz_type + count.
//
// Run with:
//   cd his-ops-observatory
//   go test ./tests/... -run TestMainPath_HissqlToStore -v
package tests

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"his-ops-observatory/internal/collect/hissql"
	"his-ops-observatory/internal/store"
)

// TestMainPath_HissqlToStore verifies the core T3 path:
//   mock DSN → hissql collector → SQLite store → count + biz_type match.
func TestMainPath_HissqlToStore(t *testing.T) {
	// Fresh on-disk DB in a temp dir so each run is isolated.
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "hisops.db")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelWarn,
	}))

	c := hissql.New(hissql.Config{
		DSN:       "mock://register",
		View:      "register",
		Interval:  100 * time.Millisecond,
		MachineID: "test-machine",
	}, st, logger)

	// Drive two ticks directly via the exported QueryFn seam-equivalent
	// path: Run() blocks on its ticker, so we let the immediate-tick
	// branch fire once and then explicitly insert a second event to
	// confirm the dedup key behaves under repeated inserts.
	runCtx, runCancel := context.WithCancel(ctx)
	doneCh := make(chan struct{})
	go func() {
		defer close(doneCh)
		_ = c.Run(runCtx)
	}()
	// Give the immediate tick + at least one interval tick to land.
	time.Sleep(300 * time.Millisecond)
	runCancel()
	<-doneCh

	// Idempotency check: re-insert a row with the same composite key.
	// This simulates the scenario where the runtime fires a tick that
	// produces an event identical to an earlier one (e.g. a hot-loop
	// collector with seq reset on restart).
	dup := store.Event{
		Source:    "his-sql",
		BizType:   "register",
		DeviceID:  "view-register",
		TsMs:      1, // sentinel: any real ingest uses UnixMilli()
		Seq:       0,
		MachineID: "test-machine",
	}
	inserted, err := st.Insert(ctx, dup)
	if err != nil {
		t.Fatalf("first insert: %v", err)
	}
	if !inserted {
		t.Fatal("expected first insert to be a new row")
	}
	inserted2, err := st.Insert(ctx, dup)
	if err != nil {
		t.Fatalf("dup insert: %v", err)
	}
	if inserted2 {
		t.Fatal("expected duplicate composite key to be ignored (INSERT OR IGNORE)")
	}

	evs, err := st.Recent(ctx, 50)
	if err != nil {
		t.Fatalf("recent: %v", err)
	}
	if len(evs) == 0 {
		t.Fatal("expected at least one event after ticks; got 0")
	}
	// First row in Recent is the newest. At least one must be from
	// the his-sql source with biz_type=register.
	found := false
	for _, e := range evs {
		if e.Source == "his-sql" && e.BizType == "register" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected a his-sql/register row, got: %+v", evs)
	}

	// Sanity: count is monotonically non-decreasing for the register
	// mock. mockRows(register) returns 8..11, so total should be ≥ 1.
	total := int64(0)
	for _, e := range evs {
		if e.Source == "his-sql" && e.BizType == "register" {
			total += e.Count
		}
	}
	if total <= 0 {
		t.Fatalf("expected non-zero total count for his-sql/register, got %d", total)
	}
}
