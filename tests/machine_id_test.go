// Package tests — machine_id_test.go: T21 multi-host machine_id isolation
// contract. The store, the audit query endpoint, and the env-driven
// resolver must together guarantee that two service instances running
// in different physical rooms (主备机房 / 灾备演练) keep independent
// dedup namespaces — and that /api/events?machine_id=room-A does not
// leak events from room-B.
//
// Coverage:
//   1. TestMachineID_TwoHostsConcurrentInsert — two stores, two machine
//      ids, same composite key on each → 2 rows, no cross-shadow.
//   2. TestMachineID_QueryFilter — RecentByMachine scopes correctly;
//      empty filter returns all hosts.
//   3. TestMachineID_DefaultHostname — no env var → resolver uses
//      os.Hostname(); whitespace-only env var → also falls through.
//   4. TestMachineID_MigrationPreservesOldData — a v1-schema DB
//      (NOT NULL machine_id, 4-col UNIQUE) is upgraded in-place;
//      pre-existing rows survive the v1→v2 rebuild.
//
// Run with:
//   cd his-ops-observatory
//   go test ./tests/... -run TestMachineID -v
package tests

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"his-ops-observatory/internal/collect"
	"his-ops-observatory/internal/store"

	_ "modernc.org/sqlite" // for raw sqlite3 access in the migration test
)

// TestMachineID_TwoHostsConcurrentInsert simulates two service
// instances (main room + backup room) running side-by-side and
// ingesting the SAME composite key (source, device_id, ts_ms, seq).
// Pre-T21 these would have collided on the 4-col UNIQUE key and one
// would have silently shadowed the other. With the v2 5-col UNIQUE
// key (machine_id, source, device_id, ts_ms, seq), each host keeps
// its own namespace and both rows must persist.
func TestMachineID_TwoHostsConcurrentInsert(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "hisops.db")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	// Identical composite key on both hosts — only the machine_id differs.
	// This is the exact "two collectors, one device, one tick" race that
	// T21 is designed to stop shadowing.
	commonKey := store.Event{
		Source:   "his-sql",
		BizType:  "register",
		DeviceID: "view-register",
		TsMs:     1_700_000_000_000,
		Seq:      1,
		Raw:      `{"count": 3}`,
	}

	roomA := commonKey
	roomA.MachineID = "room-A"
	roomB := commonKey
	roomB.MachineID = "room-B"

	okA, err := st.Insert(ctx, roomA)
	if err != nil {
		t.Fatalf("insert room-A: %v", err)
	}
	if !okA {
		t.Fatal("room-A: expected inserted=true on first row")
	}
	okB, err := st.Insert(ctx, roomB)
	if err != nil {
		t.Fatalf("insert room-B: %v", err)
	}
	if !okB {
		t.Fatal("room-B: expected inserted=true (no cross-shadow under v2 key)")
	}

	// Re-insert each: idempotency still holds PER machine_id.
	okA2, err := st.Insert(ctx, roomA)
	if err != nil {
		t.Fatalf("insert room-A (dup): %v", err)
	}
	if okA2 {
		t.Fatal("room-A: expected inserted=false on duplicate composite key")
	}
	okB2, err := st.Insert(ctx, roomB)
	if err != nil {
		t.Fatalf("insert room-B (dup): %v", err)
	}
	if okB2 {
		t.Fatal("room-B: expected inserted=false on duplicate composite key")
	}

	// Final state: exactly two rows, one per host.
	n, err := st.Count(ctx)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 2 {
		t.Fatalf("count: got %d, want 2 (one row per machine_id)", n)
	}
}

// TestMachineID_QueryFilter exercises RecentByMachine — the read
// path that the dashboard and the audit query endpoint rely on. The
// filter is exact-match (not substring) to prevent a stray
// ?machine_id=room from matching both room-A and room-B; this test
// pins that contract.
func TestMachineID_QueryFilter(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "hisops.db")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	// Three hosts, three events each, with different ts_ms so we
	// can also assert the ordering comes back newest-first.
	hosts := []string{"room-A", "room-B", "room-C"}
	base := int64(1_700_000_000_000)
	for i, h := range hosts {
		for j := 0; j < 3; j++ {
			_, err := st.Insert(ctx, store.Event{
				Source:    "his-sql",
				BizType:   "register",
				DeviceID:  "view-register",
				TsMs:      base + int64(i*10) + int64(j),
				Seq:       int64(j + 1),
				MachineID: h,
				Raw:       `{"count": 1}`,
			})
			if err != nil {
				t.Fatalf("insert host=%s j=%d: %v", h, j, err)
			}
		}
	}

	// Filter per host: exactly 3 events, all with that machine_id.
	for _, h := range hosts {
		evs, err := st.RecentByMachine(ctx, 50, h)
		if err != nil {
			t.Fatalf("recent(%s): %v", h, err)
		}
		if len(evs) != 3 {
			t.Fatalf("host=%s: got %d events, want 3", h, len(evs))
		}
		for _, e := range evs {
			if e.MachineID != h {
				t.Fatalf("host=%s: leaked machine_id %q in result", h, e.MachineID)
			}
		}
	}

	// Empty filter: returns all hosts (Recent() fallback path).
	all, err := st.RecentByMachine(ctx, 50, "")
	if err != nil {
		t.Fatalf("recent(all): %v", err)
	}
	if len(all) != 9 {
		t.Fatalf("recent(all): got %d, want 9", len(all))
	}

	// Substring-like filter MUST NOT match — exact-match contract.
	// "room" alone must return 0 rows even though all three host
	// ids share that prefix.
	sub, err := st.RecentByMachine(ctx, 50, "room")
	if err != nil {
		t.Fatalf("recent(room): %v", err)
	}
	if len(sub) != 0 {
		t.Fatalf("recent(room): got %d, want 0 (exact match required)", len(sub))
	}

	// Unknown host: 0 rows, no error.
	none, err := st.RecentByMachine(ctx, 50, "room-Z")
	if err != nil {
		t.Fatalf("recent(room-Z): %v", err)
	}
	if len(none) != 0 {
		t.Fatalf("recent(room-Z): got %d, want 0", len(none))
	}
}

// TestMachineID_DefaultHostname pins the resolver's fallback chain:
//   1. HISOPS_MACHINE_ID set, non-empty → use it verbatim
//   2. HISOPS_MACHINE_ID set, whitespace-only → ignore, fall through
//   3. HISOPS_MACHINE_ID unset → use os.Hostname()
//   4. (defense-in-depth, not directly asserted) Hostname fails →
//      "unknown-host" sentinel
//
// The resolver is cached via sync.Once, so each subtest must call
// collect.Reset() after re-setting the env var.
func TestMachineID_DefaultHostname(t *testing.T) {
	realHost, err := os.Hostname()
	if err != nil || strings.TrimSpace(realHost) == "" {
		// os.Hostname() failing is exotic on the supported platforms,
		// but we still want the test to run meaningfully.
		realHost = "test-host"
	}

	cases := []struct {
		name    string
		envVal  string
		setEnv  bool
		want    string
	}{
		{
			name:   "env_set_explicit",
			envVal: "room-A",
			setEnv: true,
			want:   "room-A",
		},
		{
			name:   "env_set_with_surrounding_whitespace",
			envVal: "  room-B  ",
			setEnv: true,
			want:   "room-B",
		},
		{
			name:   "env_set_whitespace_only_falls_through",
			envVal: "   \t  ",
			setEnv: true,
			want:   realHost,
		},
		{
			name:   "env_unset_uses_hostname",
			setEnv: false,
			want:   realHost,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(func() {
				_ = os.Unsetenv(collect.EnvMachineID)
				collect.Reset()
			})

			if tc.setEnv {
				t.Setenv(collect.EnvMachineID, tc.envVal)
			} else {
				_ = os.Unsetenv(collect.EnvMachineID)
			}
			collect.Reset()

			got := collect.Resolve()
			if got != tc.want {
				t.Fatalf("Resolve() = %q, want %q", got, tc.want)
			}

			// Cached: a second call must return the same value even
			// if the env var is mutated in between.
			if tc.setEnv {
				_ = os.Unsetenv(collect.EnvMachineID)
			} else {
				t.Setenv(collect.EnvMachineID, "should-not-be-seen")
			}
			got2 := collect.Resolve()
			if got2 != got {
				t.Fatalf("Resolve() not cached: first=%q, second=%q", got, got2)
			}
		})
	}
}

// TestMachineID_MigrationPreservesOldData simulates a T21 upgrade
// against a v1-schema DB (NOT NULL machine_id, 4-col UNIQUE). The
// store.Open path runs ensureV2Schema during boot; we exercise it
// against a pre-populated v1 DB and assert that:
//   - the schema is rebuilt to the v2 shape (machine_id NULLABLE,
//     5-col UNIQUE)
//   - every pre-existing row survives, with its machine_id = ''
//     preserved (the v1 default for callers that didn't yet set the
//     field).
//
// We do NOT call store.Open to seed the v1 DB — that would auto-
// upgrade on the first Open. Instead we open the raw sqlite3 driver
// and create the v1 DDL by hand. Then we call store.Open, which
// triggers the migration, and verify both the schema probe and the
// row count.
func TestMachineID_MigrationPreservesOldData(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "hisops.db")

	// Step 1: open raw sqlite3 and create the v1 schema.
	raw, err := sql.Open("sqlite", "file:"+dbPath+"?_journal_mode=WAL&_busy_timeout=5000")
	if err != nil {
		t.Fatalf("raw open: %v", err)
	}
	t.Cleanup(func() { _ = raw.Close() })

	const v1DDL = `
CREATE TABLE events (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    source       TEXT    NOT NULL,
    biz_type     TEXT    NOT NULL DEFAULT '',
    count        INTEGER NOT NULL DEFAULT 0,
    amount_total INTEGER NOT NULL DEFAULT 0,
    device_id    TEXT    NOT NULL DEFAULT '',
    ts_ms        INTEGER NOT NULL,
    seq          INTEGER NOT NULL DEFAULT 0,
    machine_id   TEXT    NOT NULL DEFAULT '',
    raw          TEXT    NOT NULL DEFAULT '',
    created_at   INTEGER NOT NULL DEFAULT (CAST(strftime('%s','now') AS INTEGER) * 1000),
    UNIQUE (source, device_id, ts_ms, seq)
);
CREATE INDEX idx_events_ts_ms   ON events (ts_ms);
CREATE INDEX idx_events_source  ON events (source);
CREATE INDEX idx_events_biztype ON events (biz_type);
`
	if _, err := raw.Exec(v1DDL); err != nil {
		t.Fatalf("raw v1 DDL: %v", err)
	}

	// Step 2: seed three v1 rows. machine_id stays at the v1 default
	// (''), matching the pre-T21 caller behaviour.
	for i := 0; i < 3; i++ {
		_, err := raw.Exec(
			`INSERT INTO events (source, biz_type, count, amount_total, device_id, ts_ms, seq, machine_id, raw) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			"his-sql", "register", int64(i+1), int64(0),
			"view-register", int64(1_700_000_000_000+i), int64(i+1),
			"", `{"count": 1}`,
		)
		if err != nil {
			t.Fatalf("raw seed %d: %v", i, err)
		}
	}

	// Sanity: 3 rows present under the v1 schema.
	var seeded int64
	if err := raw.QueryRow(`SELECT COUNT(*) FROM events`).Scan(&seeded); err != nil {
		t.Fatalf("seeded count: %v", err)
	}
	if seeded != 3 {
		t.Fatalf("pre-migration count: got %d, want 3", seeded)
	}
	_ = raw.Close()

	// Step 3: store.Open must run ensureV2Schema transparently and
	// bring the DB up to the v2 shape.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("store.Open (v1→v2): %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	// Step 4: row count survives the rebuild.
	n, err := st.Count(ctx)
	if err != nil {
		t.Fatalf("post-migration count: %v", err)
	}
	if n != 3 {
		t.Fatalf("post-migration count: got %d, want 3", n)
	}

	// Step 5: every pre-existing row is still readable via
	// RecentByMachine("") (the all-hosts fallback). The machine_id
	// field on each row must remain "" — COALESCE during the
	// migration should NOT have rewritten it to NULL or any other
	// sentinel.
	all, err := st.RecentByMachine(ctx, 50, "")
	if err != nil {
		t.Fatalf("post-migration recent: %v", err)
	}
	if len(all) != 3 {
		t.Fatalf("post-migration recent: got %d, want 3", len(all))
	}
	for i, e := range all {
		if e.MachineID != "" {
			t.Fatalf("row %d: machine_id = %q, want \"\" (v1 default preserved)", i, e.MachineID)
		}
		if e.DeviceID != "view-register" {
			t.Fatalf("row %d: device_id = %q, want \"view-register\"", i, e.DeviceID)
		}
	}

	// Step 6: a fresh insert under a new machine_id must NOT
	// collide with the v1-legacy '' rows, because the v2 UNIQUE
	// key starts with machine_id. This is the whole point of the
	// migration: pre-T21 rows and post-T21 rows coexist without
	// shadowing each other.
	ok, err := st.Insert(ctx, store.Event{
		Source:    "his-sql",
		BizType:   "register",
		DeviceID:  "view-register",
		TsMs:      1_700_000_000_500, // fresh ts, no collision
		Seq:       1,
		MachineID: "room-A",
		Raw:       `{"count": 1}`,
	})
	if err != nil {
		t.Fatalf("post-migration insert: %v", err)
	}
	if !ok {
		t.Fatal("post-migration insert: expected inserted=true")
	}
	n2, err := st.Count(ctx)
	if err != nil {
		t.Fatalf("post-migration-insert count: %v", err)
	}
	if n2 != 4 {
		t.Fatalf("post-migration-insert count: got %d, want 4 (3 legacy + 1 new)", n2)
	}
}
