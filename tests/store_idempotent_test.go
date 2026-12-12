// Package tests — store_idempotent_test.go: composite-key dedup contract
// for the event store. The (source, device_id, ts_ms, seq) UNIQUE
// constraint must collapse duplicate ingest into a single row, both
// via Insert (single-row path) and InsertBatch (transactional path).
//
// This is the safety net for a hot-loop collector whose seq counter
// resets on restart, or a webhook that retries on a 5xx. We must NOT
// double-count the same event.
//
// Run with:
//   cd his-ops-observatory
//   go test ./tests/... -run TestStore_Idempotent -v
package tests

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"his-ops-observatory/internal/store"
)

// TestStore_IdempotentSingleInsert asserts that calling Insert twice
// with the same composite key writes exactly one row. The second call
// returns inserted=false (silently dropped by INSERT OR IGNORE), and
// Count() reads 1.
func TestStore_IdempotentSingleInsert(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "hisops.db")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	ev := store.Event{
		Source:    "his-sql",
		BizType:   "register",
		DeviceID:  "view-register",
		TsMs:      1_700_000_000_000, // fixed sentinel for deterministic dedup
		Seq:       42,
		MachineID: "test-machine",
		Raw:       `{"count": 9}`,
	}

	// First insert — must succeed and report inserted=true.
	first, err := st.Insert(ctx, ev)
	if err != nil {
		t.Fatalf("first insert: %v", err)
	}
	if !first {
		t.Fatal("expected first insert to report inserted=true")
	}

	// Second insert with the identical composite key — must be
	// silently dropped. The error is nil; the bool is false.
	second, err := st.Insert(ctx, ev)
	if err != nil {
		t.Fatalf("second insert should be a no-op, got error: %v", err)
	}
	if second {
		t.Fatal("expected second insert to report inserted=false (dedup)")
	}

	// Third insert with a tweaked Raw value but the same composite
	// key. The UNIQUE constraint fires on (source, device_id, ts_ms,
	// seq) — Raw is not part of the key, so the new value must NOT
	// overwrite the original. This protects against a hot-loop
	// collector whose Raw serializer differs across calls.
	ev.Raw = `{"count": 999}`
	third, err := st.Insert(ctx, ev)
	if err != nil {
		t.Fatalf("third insert: %v", err)
	}
	if third {
		t.Fatal("expected third insert to report inserted=false (Raw not in key)")
	}

	n, err := st.Count(ctx)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected exactly 1 row after 3 dedup'd inserts, got %d", n)
	}

	// Sanity: the row's Raw must be the FIRST value, not the third.
	// This proves the third insert was a no-op rather than an upsert.
	evs, err := st.Recent(ctx, 10)
	if err != nil {
		t.Fatalf("recent: %v", err)
	}
	if len(evs) != 1 {
		t.Fatalf("expected 1 row from Recent, got %d", len(evs))
	}
	if evs[0].Raw != `{"count": 9}` {
		t.Fatalf("Raw was overwritten — got %q, want %q", evs[0].Raw, `{"count": 9}`)
	}
}

// TestStore_IdempotentBatchCollapses asserts that InsertBatch with
// several rows sharing the same composite key writes exactly one
// new row and returns inserted=1. The rest are collapsed by
// INSERT OR IGNORE inside the transaction.
func TestStore_IdempotentBatchCollapses(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "hisops.db")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	now := time.Now().UnixMilli()
	mk := func(seq int64) store.Event {
		return store.Event{
			Source:    "his-sql",
			BizType:   "register",
			DeviceID:  "view-register",
			TsMs:      now,
			Seq:       seq,
			MachineID: "test-machine",
			Raw:       `{"count": 1}`,
		}
	}
	// Three rows with the SAME composite key (seq=1), plus a distinct
	// row (seq=2) that should land as a second row. Total inserted=2.
	batch := []store.Event{mk(1), mk(1), mk(1), mk(2)}

	inserted, err := st.InsertBatch(ctx, batch)
	if err != nil {
		t.Fatalf("insert batch: %v", err)
	}
	if inserted != 2 {
		t.Fatalf("expected inserted=2 (one per distinct composite key), got %d", inserted)
	}

	n, err := st.Count(ctx)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 2 {
		t.Fatalf("expected 2 rows after batch with internal dupes, got %d", n)
	}
}

// TestStore_DistinctKeysAreIndependent asserts the inverse case: rows
// that differ in any of (source, device_id, ts_ms, seq) must all land.
// This protects against a too-aggressive dedup that over-collapses.
func TestStore_DistinctKeysAreIndependent(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "hisops.db")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	base := store.Event{
		Source:    "his-sql",
		BizType:   "register",
		DeviceID:  "view-register",
		TsMs:      1_700_000_000_000,
		Seq:       1,
		MachineID: "test-machine",
	}

	variants := []store.Event{
		base,                                  // identical
		{Source: "syslog", DeviceID: "view-register", TsMs: base.TsMs, Seq: 1}, // different source
		{Source: "his-sql", DeviceID: "view-pay", TsMs: base.TsMs, Seq: 1},     // different device
		{Source: "his-sql", DeviceID: "view-register", TsMs: base.TsMs + 1, Seq: 1}, // different ts
		{Source: "his-sql", DeviceID: "view-register", TsMs: base.TsMs, Seq: 2},     // different seq
	}

	for i, ev := range variants {
		inserted, err := st.Insert(ctx, ev)
		if err != nil {
			t.Fatalf("variant %d: insert: %v", i, err)
		}
		if !inserted {
			t.Fatalf("variant %d: expected inserted=true, got false (over-dedup)", i)
		}
	}

	n, err := st.Count(ctx)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 5 {
		t.Fatalf("expected 5 distinct rows, got %d", n)
	}
}
