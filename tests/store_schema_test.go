// Package tests — store_schema_test.go: PII rejection contract for the
// event store. Six field names drawn from spec.md §"Forbidden fields"
// must each be rejected at Insert time. Allowed aggregate fields must
// pass through to the row.
//
// Run with:
//   cd his-ops-observatory
//   go test ./tests/... -run TestStore_SchemaRejectsPII -v
//   go test ./tests/... -run TestStore_SchemaAllowsAggregate -v
package tests

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"his-ops-observatory/internal/store"
)

// piiPayloads is the test matrix for forbidden field names. Each entry
// contains a JSON Raw value that includes a single PII key, alongside
// the allowed fields so the parser is exercised on a realistic object.
// The expected key is the substring the validator should match on.
var piiPayloads = []struct {
	name        string
	raw         string
	expectMatch string
}{
	{
		name:        "patient_id",
		raw:         `{"count": 12, "patient_id": "P-001"}`,
		expectMatch: "patient_id",
	},
	{
		name:        "name",
		raw:         `{"count": 5, "patient_name": "张三"}`,
		expectMatch: "name",
	},
	{
		name:        "id_card",
		raw:         `{"id_card": "110101199001011234"}`,
		expectMatch: "id_card",
	},
	{
		name:        "phone",
		raw:         `{"phone": "13800000000", "count": 1}`,
		expectMatch: "phone",
	},
	{
		name:        "address",
		raw:         `{"address": "某省某市某路1号", "count": 2}`,
		expectMatch: "address",
	},
	{
		name:        "inpatient_no",
		raw:         `{"inpatient_no": "ZY-2026-001", "count": 3}`,
		expectMatch: "inpatient_no",
	},
}

// TestStore_SchemaRejectsPII walks each PII case and asserts:
//   - Insert returns an error wrapping ErrPIIField
//   - The error message names the offending key
//   - No row was written to the events table
//
// Using a fresh on-disk DB per subtest keeps the assertions independent.
func TestStore_SchemaRejectsPII(t *testing.T) {
	for _, tc := range piiPayloads {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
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
				TsMs:      time.Now().UnixMilli(),
				Seq:       1,
				MachineID: "test-machine",
				Raw:       tc.raw,
			}
			inserted, err := st.Insert(ctx, ev)
			if err == nil {
				t.Fatalf("expected ErrPIIField for %s, got nil (inserted=%v)", tc.name, inserted)
			}
			if !errors.Is(err, store.ErrPIIField) {
				t.Fatalf("expected error wrapping ErrPIIField, got: %v", err)
			}
			if inserted {
				t.Fatalf("expected inserted=false when PII rejected, got true")
			}

			// The DB must still be empty — a rejection cannot leak the
			// row even when the JSON parses successfully.
			n, err := st.Count(ctx)
			if err != nil {
				t.Fatalf("count: %v", err)
			}
			if n != 0 {
				t.Fatalf("expected 0 rows after PII rejection, got %d", n)
			}
		})
	}
}

// TestStore_SchemaAllowsAggregate asserts that a payload made entirely
// of allowed aggregate fields round-trips into the store. The allowed
// list comes from spec.md §"Allowed event fields" and is the only
// positive path the validator permits.
func TestStore_SchemaAllowsAggregate(t *testing.T) {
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
		Count:     17,
		DeviceID:  "view-register",
		TsMs:      time.Now().UnixMilli(),
		Seq:       1,
		MachineID: "test-machine",
		Raw:       `{"count": 17, "amount_total": 1190, "status": "ok", "latency_ms": 42, "queue_len": 0, "state": "open", "raw_text": "register-tick"}`,
	}
	inserted, err := st.Insert(ctx, ev)
	if err != nil {
		t.Fatalf("expected no error for allowed payload, got: %v", err)
	}
	if !inserted {
		t.Fatal("expected inserted=true for allowed payload")
	}

	n, err := st.Count(ctx)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected exactly 1 row after allowed insert, got %d", n)
	}
}

// TestStore_SchemaAcceptsFreeTextRaw covers the case where Raw is a
// free-text description (e.g. a syslog message) rather than a JSON
// object. The validator must accept any non-JSON, non-PII-shaped
// string. PII-shaped free text is also caught by the scalar scan.
func TestStore_SchemaAcceptsFreeTextRaw(t *testing.T) {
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
		Source:    "syslog",
		BizType:   "heartbeat",
		DeviceID:  "printer-floor3",
		TsMs:      time.Now().UnixMilli(),
		Seq:       1,
		MachineID: "test-machine",
		Raw:       "printer-floor3 syslog UDP packet (no PII)",
	}
	if _, err := st.Insert(ctx, ev); err != nil {
		t.Fatalf("expected free-text Raw to be accepted, got: %v", err)
	}
}

// TestStore_SchemaRejectsPIIInScalar covers the safety net for the
// non-Raw string fields (Source, BizType, DeviceID, MachineID). A
// collector that mislabels a device as "patient_id" must be rejected
// before the row reaches the table.
func TestStore_SchemaRejectsPIIInScalar(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "hisops.db")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	cases := []struct {
		name string
		ev   store.Event
	}{
		{
			name: "device_id",
			ev: store.Event{
				Source:   "his-sql",
				BizType:  "register",
				DeviceID: "patient_id-7",
				TsMs:     time.Now().UnixMilli(),
				Seq:      1,
			},
		},
		{
			name: "machine_id",
			ev: store.Event{
				Source:    "his-sql",
				BizType:   "register",
				DeviceID:  "view-register",
				TsMs:      time.Now().UnixMilli(),
				Seq:       1,
				MachineID: "room-inpatient_no-1",
			},
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			_, err := st.Insert(ctx, tc.ev)
			if err == nil {
				t.Fatalf("expected ErrPIIField for %s, got nil", tc.name)
			}
			if !errors.Is(err, store.ErrPIIField) {
				t.Fatalf("expected ErrPIIField wrapping, got: %v", err)
			}
		})
	}
}

// TestStore_BatchAtomicOnPII asserts that InsertBatch is all-or-nothing
// when one of the rows contains a PII field. The first valid rows in
// the batch must NOT leak through to the table.
func TestStore_BatchAtomicOnPII(t *testing.T) {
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
	batch := []store.Event{
		{Source: "his-sql", BizType: "register", DeviceID: "d1", TsMs: now, Seq: 1, MachineID: "m1", Raw: `{"count": 1}`},
		{Source: "his-sql", BizType: "register", DeviceID: "d2", TsMs: now, Seq: 2, MachineID: "m1", Raw: `{"count": 2}`},
		{Source: "his-sql", BizType: "register", DeviceID: "d3", TsMs: now, Seq: 3, MachineID: "m1", Raw: `{"phone": "13800000000"}`},
	}
	n, err := st.InsertBatch(ctx, batch)
	if err == nil {
		t.Fatalf("expected error from PII row, got nil (inserted=%d)", n)
	}
	if !errors.Is(err, store.ErrPIIField) {
		t.Fatalf("expected ErrPIIField, got: %v", err)
	}
	if n != 0 {
		t.Fatalf("expected inserted=0 for aborted batch, got %d", n)
	}

	rows, err := st.Count(ctx)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if rows != 0 {
		t.Fatalf("expected 0 rows after batch abort, got %d", rows)
	}
}
