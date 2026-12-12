// Package tests — archive_journald_test.go: 30-day cold archive end-to-end.
//
// The migrator's contract is:
//  1. Events older than hot-days are written to a per-month journald
//     file under data/archive/YYYY-MM.journald.
//  2. The same events are deleted from the hot SQLite events table.
//  3. An audit row of kind=archive-migrate is appended to the audit
//     log so the on-call can grep "when did the last sweep fire".
//  4. Month files older than the retention window are pruned.
//
// These tests use a fixed clock so 30d-old events and 400d-old
// archive files are deterministic.
package tests

import (
	"context"
	"encoding/json"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"his-ops-observatory/internal/archive"
	"his-ops-observatory/internal/audit"
	"his-ops-observatory/internal/store"
)

// fixedClock returns a clock fn anchored at t.
func fixedClock(t time.Time) func() time.Time { return func() time.Time { return t } }

// newMigratorStack builds a Store + Writer + audit.Writer + Migrator
// rooted in dir with a frozen clock. The clock can be advanced by
// the caller by injecting a different time.Time before RunOnce.
func newMigratorStack(t *testing.T, dir string, now time.Time) (*archive.Migrator, *store.Store, *audit.Writer, *archive.Writer) {
	t.Helper()
	st, err := store.Open(context.Background(), filepath.Join(dir, "hisops.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	w, err := archive.NewWriter(archive.WriterConfig{DataDir: dir, Clock: fixedClock(now)})
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	a := audit.NewWithWriter(io.Discard)
	m, err := archive.NewMigrator(archive.MigratorConfig{
		Store:         st,
		Writer:        w,
		Audit:         a,
		HotDays:       30,
		RetentionDays: 365,
		Clock:         fixedClock(now),
	})
	if err != nil {
		t.Fatalf("new migrator: %v", err)
	}
	return m, st, a, w
}

// TestArchive_JournaldLineFormat: a single Write produces a flat
// key=value line with alphabetised fields and RFC3339Nano ts.
func TestArchive_JournaldLineFormat(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 10, 17, 3, 0, 0, 0, time.UTC)
	w, err := archive.NewWriter(archive.WriterConfig{DataDir: dir, Clock: fixedClock(now)})
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	ev := store.Event{
		Source:      "hissql",
		BizType:     "register",
		Count:       42,
		AmountTotal: 12345,
		DeviceID:    "printer-01",
		TsMs:        now.UnixMilli(),
		Seq:         17,
		MachineID:   "hisops-01",
		Raw:         "his-sql register tick",
	}
	path, err := w.Write(ev)
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	wantPath := filepath.Join(dir, "archive", "2026-10.journald")
	if path != wantPath {
		t.Fatalf("path: got=%q want=%q", path, wantPath)
	}

	data, err := readAll(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	line := strings.TrimSpace(string(data))
	// alphabetised, space-separated
	required := []string{
		"amount_total=", "biz_type=", "count=", "device_id=",
		"machine_id=", "message=", "prio=", "seq=", "source=", "ts=",
	}
	for _, k := range required {
		if !strings.Contains(line, k) {
			t.Errorf("line missing key %q: %q", k, line)
		}
	}
	// ts must be the RFC3339Nano of ev.TsMs
	if !strings.Contains(line, "ts=2026-10-17T03:00:00Z") {
		t.Errorf("line missing RFC3339Nano ts: %q", line)
	}
	// values with spaces must be quoted (message)
	if !strings.Contains(line, `message="his-sql register tick"`) {
		t.Errorf("line missing quoted message: %q", line)
	}
	// and keys must be in alphabetical order
	if !strings.HasPrefix(line, "amount_total=") {
		t.Errorf("line not alphabetised: %q", line)
	}
}

// TestArchive_PerMonthFileRotation: two events in different months
// produce two distinct YYYY-MM.journald files.
func TestArchive_PerMonthFileRotation(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 10, 17, 3, 0, 0, 0, time.UTC)
	w, err := archive.NewWriter(archive.WriterConfig{DataDir: dir, Clock: fixedClock(now)})
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	ev := func(tsMs int64) store.Event {
		return store.Event{
			Source: "hissql", BizType: "register", Count: 1,
			DeviceID: "printer-01", TsMs: tsMs, Seq: 1, MachineID: "hisops-01",
		}
	}
	if _, err := w.Write(ev(time.Date(2026, 9, 15, 10, 0, 0, 0, time.UTC).UnixMilli())); err != nil {
		t.Fatalf("write sep: %v", err)
	}
	if _, err := w.Write(ev(time.Date(2026, 10, 17, 3, 0, 0, 0, time.UTC).UnixMilli())); err != nil {
		t.Fatalf("write oct: %v", err)
	}

	months, err := w.ListMonths()
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(months) != 2 || months[0] != "2026-09" || months[1] != "2026-10" {
		t.Fatalf("months: got=%v want=[2026-09 2026-10]", months)
	}
}

// TestArchive_MigrateMovesOldEventsAndClearsHot: insert events older
// than 30 days, run RunOnce, assert:
//   - journal file is non-empty
//   - SQLite Count is 0
//   - ListMonths returns the migrated month
func TestArchive_MigrateMovesOldEventsAndClearsHot(t *testing.T) {
	dir := t.TempDir()
	// "Now" anchored 2026-10-17. Hot window 30d -> cutoff = 2026-09-17.
	now := time.Date(2026, 10, 17, 3, 0, 0, 0, time.UTC)
	m, st, _, w := newMigratorStack(t, dir, now)
	defer func() { _ = w.Close() }()

	ctx := context.Background()
	// Three 31d-old events (before 2026-09-17) + two fresh events
	// (after 2026-09-17). Migrate must move only the three.
	old1 := now.AddDate(0, 0, -31).UnixMilli()
	old2 := now.AddDate(0, 0, -45).UnixMilli()
	old3 := now.AddDate(0, 0, -60).UnixMilli()
	fresh1 := now.AddDate(0, 0, -5).UnixMilli()
	fresh2 := now.AddDate(0, 0, -1).UnixMilli()
	for i, ms := range []int64{old1, old2, old3, fresh1, fresh2} {
		_, err := st.Insert(ctx, store.Event{
			Source: "hissql", BizType: "register", Count: int64(i + 1),
			AmountTotal: int64(i+1) * 100,
			DeviceID:    "printer-01",
			TsMs:        ms,
			Seq:         int64(i + 1),
			MachineID:   "hisops-01",
			Raw:         "register tick",
		})
		if err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	beforeAll, err := st.Count(ctx)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if beforeAll != 5 {
		t.Fatalf("count before: got=%d want=5", beforeAll)
	}

	res, err := m.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if res.RowsArchived != 3 {
		t.Errorf("rows_archived: got=%d want=3", res.RowsArchived)
	}
	if len(res.Files) == 0 {
		t.Errorf("files: empty, expected at least one")
	}

	afterAll, err := st.Count(ctx)
	if err != nil {
		t.Fatalf("count after: %v", err)
	}
	if afterAll != 2 {
		t.Errorf("count after: got=%d want=2 (only the fresh rows should remain)", afterAll)
	}

	months, err := w.ListMonths()
	if err != nil {
		t.Fatalf("list months: %v", err)
	}
	// 31d-old events from 2026-09-16 land in 2026-09, 45d-old (2026-09-02)
	// and 60d-old (2026-08-18) in their respective months. So at least
	// 2026-08 + 2026-09 must be present.
	if len(months) < 2 {
		t.Errorf("months: got=%v want at least 2", months)
	}
	hasSep := false
	for _, m := range months {
		if m == "2026-09" {
			hasSep = true
		}
	}
	if !hasSep {
		t.Errorf("months missing 2026-09: %v", months)
	}
}

// TestArchive_RetentionPrunesOldFiles: a month file from 2024-09
// (well outside 365d retention from 2026-10-17) is deleted by
// RunOnce.
func TestArchive_RetentionPrunesOldFiles(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 10, 17, 3, 0, 0, 0, time.UTC)
	_, st, _, w := newMigratorStack(t, dir, now)
	defer func() { _ = w.Close() }()

	// Pre-write an old month file by hand so we don't need to insert
	// 400 days of events.
	oldPath := filepath.Join(w.Dir(), "2024-09.journald")
	if err := writeAll(oldPath, []byte("ts=2024-09-15T10:00:00Z prio=6 source=hissql biz_type=register count=1 amount_total=0 device_id=printer-01 seq=1 machine_id=hisops-01\n")); err != nil {
		t.Fatalf("seed old file: %v", err)
	}

	ctx := context.Background()
	// Insert nothing — empty migration is fine; we just want the
	// retention pass to fire.
	if _, err := st.Insert(ctx, store.Event{
		Source: "hissql", BizType: "register", Count: 1,
		DeviceID: "printer-02", TsMs: now.AddDate(0, 0, -1).UnixMilli(),
		Seq: 1, MachineID: "hisops-01", Raw: "fresh",
	}); err != nil {
		t.Fatalf("insert: %v", err)
	}

	// Build a fresh migrator pointing at the same on-disk state so
	// RunOnce runs the prune branch.
	m, err := archive.NewMigrator(archive.MigratorConfig{
		Store:         st,
		Writer:        w,
		Audit:         audit.NewWithWriter(io.Discard),
		HotDays:       30,
		RetentionDays: 365,
		Clock:         fixedClock(now),
	})
	if err != nil {
		t.Fatalf("migrator: %v", err)
	}
	res, err := m.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if len(res.PrunedMonths) == 0 {
		t.Errorf("pruned: got=%v want at least 2024-09", res.PrunedMonths)
	}
	if _, err := readAll(oldPath); err == nil {
		t.Errorf("old file still present after retention pass")
	}
}

// TestArchive_MigrateWritesAuditRow: capturing the audit stream in
// a buffer confirms a "archive-migrate" row is emitted with the
// row count and a representative "to" (file path).
func TestArchive_MigrateWritesAuditRow(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 10, 17, 3, 0, 0, 0, time.UTC)
	st, err := store.Open(context.Background(), filepath.Join(dir, "hisops.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = st.Close() }()
	w, err := archive.NewWriter(archive.WriterConfig{DataDir: dir, Clock: fixedClock(now)})
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	defer func() { _ = w.Close() }()

	// Capture audit lines via a buffered pipe.
	auditBuf := newThreadSafeBuffer()
	aw := audit.NewWithWriter(auditBuf)

	m, err := archive.NewMigrator(archive.MigratorConfig{
		Store:         st,
		Writer:        w,
		Audit:         aw,
		HotDays:       30,
		RetentionDays: 365,
		Clock:         fixedClock(now),
	})
	if err != nil {
		t.Fatalf("migrator: %v", err)
	}

	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if _, err := st.Insert(ctx, store.Event{
			Source: "hissql", BizType: "register", Count: int64(i + 1),
			DeviceID: "printer-01",
			TsMs:     now.AddDate(0, 0, -31-(i)).UnixMilli(),
			Seq:      int64(i + 1), MachineID: "hisops-01", Raw: "old",
		}); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	if _, err := m.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}

	lines := readAllLines(t, auditBuf)
	if len(lines) == 0 {
		t.Fatalf("audit stream empty: expected at least one archive-migrate row")
	}
	var entry map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &entry); err != nil {
		t.Fatalf("audit line not JSON: %v\n%s", err, lines[0])
	}
	if entry["kind"] != "archive-migrate" {
		t.Errorf("kind: got=%v want=archive-migrate", entry["kind"])
	}
	if entry["action"] != "migrate" {
		t.Errorf("action: got=%v want=migrate", entry["action"])
	}
	// reason must mention rows=N
	reason, _ := entry["reason"].(string)
	if !strings.Contains(reason, "rows=") {
		t.Errorf("reason missing rows=: %q", reason)
	}
	if !strings.Contains(reason, "rows=2") {
		t.Errorf("reason missing rows=2: %q", reason)
	}
	// "to" is the file path of the migration
	to, _ := entry["to"].(string)
	if !strings.HasSuffix(to, ".journald") {
		t.Errorf("to not a journald path: %q", to)
	}
}

// TestArchive_ConfigFloor: HotDays < HotWindowFloor is clamped up;
// RetentionDays < 30 is clamped up. Tested by passing bogus values
// through NewMigrator and asserting the public getters.
func TestArchive_ConfigFloor(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(context.Background(), filepath.Join(dir, "hisops.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = st.Close() }()
	w, err := archive.NewWriter(archive.WriterConfig{DataDir: dir})
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	defer func() { _ = w.Close() }()

	m, err := archive.NewMigrator(archive.MigratorConfig{
		Store:         st,
		Writer:        w,
		HotDays:       1,        // floor -> 7
		RetentionDays: 5,        // floor -> 30
	})
	if err != nil {
		t.Fatalf("migrator: %v", err)
	}
	if m.HotDays() != archive.HotWindowFloor {
		t.Errorf("hot days: got=%d want=%d", m.HotDays(), archive.HotWindowFloor)
	}
	if m.RetentionDays() != 30 {
		t.Errorf("retention days: got=%d want=30", m.RetentionDays())
	}
}
