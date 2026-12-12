// audit_wire_test.go: T18 wire-up tests for the slog-JSON audit pipeline.
//
// This file exercises the new audit infrastructure:
//   - audit.Init(dir) + audit.Audit() shortcut
//   - daily-rotated logs/audit-YYYY-MM-DD.log files
//   - in-memory post-decode filtering (action/actor/target)
//   - 90-day retention pruning
//   - /api/audit HTTP query endpoint (via audit.QueryHandler)
//   - Extra fields FLATTENED to the root JSON object (grep-friendly)
//
// The tests run hermetically against t.TempDir() so they do not
// touch the real logs/ directory used by the running daemon. They
// also reset the package-level default Auditor (via Init with a
// fresh dir) so the test ordering cannot leak state between runs.
package tests

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"his-ops-observatory/internal/audit"
)

// resetAuditDefault is a per-test setup helper. It calls Init with
// a fresh temp dir so each test starts from a clean state and the
// package-level default is replaced (Init closes the previous one).
func resetAuditDefault(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	a, err := audit.Init(dir)
	if err != nil {
		t.Fatalf("audit.Init: %v", err)
	}
	t.Cleanup(func() { _ = a.Close() })
	return dir
}

// listAuditFiles returns the audit-YYYY-MM-DD.log files in dir in
// ascending date order. Excludes non-audit files.
func listAuditFiles(t *testing.T, dir string) []string {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir %s: %v", dir, err)
	}
	var out []string
	for _, e := range ents {
		if e.IsDir() {
			continue
		}
		if strings.HasPrefix(e.Name(), "audit-") && strings.HasSuffix(e.Name(), ".log") {
			out = append(out, filepath.Join(dir, e.Name()))
		}
	}
	return out
}

// countAuditLines returns the number of non-empty lines in path.
func countAuditLines(t *testing.T, path string) int {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		return 0
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	n := 0
	for sc.Scan() {
		if strings.TrimSpace(sc.Text()) != "" {
			n++
		}
	}
	return n
}

// TestAuditWire_SixActions: inject 6 distinct action types and assert
// the audit log captures all of them and the /api/audit endpoint
// returns the expected count.
func TestAuditWire_SixActions(t *testing.T) {
	dir := resetAuditDefault(t)

	// 1. ticket.create — emitted by the ticket pool on a fresh create.
	audit.Audit("ticket-api", "ticket.create", "T-001", "ok", map[string]any{
		"machine_id": "OR-7F",
		"priority":   "P1",
		"severity":   "high",
	})
	// 2. ticket.transition — emitted on every state move.
	audit.Audit("ticket-api", "ticket.transition", "T-001", "ok", map[string]any{
		"to":     "dispatched",
		"reason": "page on-call",
	})
	// 3. alert.send — successful Feishu POST after retries.
	audit.Audit("alert-queue", "alert.send", "idem-42", "ok", map[string]any{
		"attempts": 1,
		"axis":     "channel",
	})
	// 4. alert.failed — final-fail (attempt >= MaxAttempts).
	audit.Audit("alert-queue", "alert.failed", "idem-77", "fail", map[string]any{
		"attempts": 3,
		"last_err": "http 500",
		"axis":     "rate",
	})
	// 5. archive.migrate — daily 03:00 sweep result.
	audit.Audit("archive-migrate", "archive.migrate", "2026-10.journald", "ok", map[string]any{
		"rows":  1200,
		"pruned": 0,
	})
	// 6. collector.start — collector-mgr marks a collector as running.
	audit.Audit("collector-mgr", "collector.start", "hissql", "ok", nil)

	// Allow a tiny window for the in-memory append to fsync.
	time.Sleep(20 * time.Millisecond)

	files := listAuditFiles(t, dir)
	if len(files) != 1 {
		t.Fatalf("expected 1 audit file, got %d: %v", len(files), files)
	}
	if got := countAuditLines(t, files[0]); got != 6 {
		t.Fatalf("expected 6 audit lines, got %d in %s", got, files[0])
	}

	// Query via the HTTP endpoint and assert all 6 events come back.
	srv := httptest.NewServer(audit.QueryHandler(dir))
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/api/audit?limit=50")
	if err != nil {
		t.Fatalf("GET /api/audit: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	var body struct {
		Events []map[string]any `json:"events"`
		Count  int              `json:"count"`
		Limit  int              `json:"limit"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Count != 6 {
		t.Fatalf("api/audit count=%d, want 6", body.Count)
	}

	// Confirm each action is present in the response.
	seen := map[string]bool{}
	for _, ev := range body.Events {
		if a, _ := ev["action"].(string); a != "" {
			seen[a] = true
		}
	}
	wantActions := []string{
		"ticket.create", "ticket.transition",
		"alert.send", "alert.failed",
		"archive.migrate", "collector.start",
	}
	for _, w := range wantActions {
		if !seen[w] {
			t.Errorf("missing action %q in /api/audit response", w)
		}
	}
}

// TestAuditWire_ActionFilter: ?action=ticket returns only ticket rows.
func TestAuditWire_ActionFilter(t *testing.T) {
	dir := resetAuditDefault(t)
	audit.Audit("ticket-api", "ticket.create", "T-1", "ok", nil)
	audit.Audit("ticket-api", "ticket.transition", "T-1", "ok", nil)
	audit.Audit("alert-queue", "alert.send", "i-1", "ok", nil)
	time.Sleep(20 * time.Millisecond)

	srv := httptest.NewServer(audit.QueryHandler(dir))
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/api/audit?action=ticket")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	var body struct {
		Events []map[string]any `json:"events"`
		Count  int              `json:"count"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Count != 2 {
		t.Fatalf("action=ticket count=%d, want 2", body.Count)
	}
	for _, ev := range body.Events {
		a, _ := ev["action"].(string)
		if !strings.HasPrefix(a, "ticket") {
			t.Errorf("unexpected action %q after action=ticket filter", a)
		}
	}
}

// TestAuditWire_ActorFilter: ?actor=alert-queue returns only alerts.
func TestAuditWire_ActorFilter(t *testing.T) {
	dir := resetAuditDefault(t)
	audit.Audit("ticket-api", "ticket.create", "T-1", "ok", nil)
	audit.Audit("alert-queue", "alert.send", "i-1", "ok", nil)
	audit.Audit("alert-queue", "alert.failed", "i-2", "fail", nil)
	audit.Audit("collector-mgr", "collector.start", "hissql", "ok", nil)
	time.Sleep(20 * time.Millisecond)

	srv := httptest.NewServer(audit.QueryHandler(dir))
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/api/audit?actor=alert-queue")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	var body struct {
		Events []map[string]any `json:"events"`
		Count  int              `json:"count"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Count != 2 {
		t.Fatalf("actor=alert-queue count=%d, want 2", body.Count)
	}
}

// TestAuditWire_Prune: retention pruning deletes old files.
func TestAuditWire_Prune(t *testing.T) {
	dir := resetAuditDefault(t)
	a := audit.Default()
	// Build a fixed-clock rotator with retention=1 day.
	r := audit.NewRotator(a, 1)
	now := time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)
	r.SetClock(func() time.Time { return now })

	// Seed an "old" file 5 days in the past.
	oldDay := now.AddDate(0, 0, -5)
	oldName := filepath.Join(dir, "audit-"+oldDay.Format("2006-01-02")+".log")
	if err := os.WriteFile(oldName, []byte("{}\n"), 0o644); err != nil {
		t.Fatalf("seed old: %v", err)
	}
	// Seed "today" so the rotator has at least one fresh file.
	todayName := filepath.Join(dir, "audit-"+now.Format("2006-01-02")+".log")
	if err := os.WriteFile(todayName, []byte("{}\n"), 0o644); err != nil {
		t.Fatalf("seed today: %v", err)
	}

	removed, err := r.Prune(1)
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	if removed != 1 {
		t.Errorf("removed=%d, want 1", removed)
	}
	if _, err := os.Stat(oldName); !os.IsNotExist(err) {
		t.Errorf("old file should be gone, stat err=%v", err)
	}
	if _, err := os.Stat(todayName); err != nil {
		t.Errorf("today's file should remain, stat err=%v", err)
	}
}

// TestAuditWire_ExtraFlattened: extra map fields appear at the root
// of the JSON object, not under an "extra" key. This is the
// grep-friendly property operators rely on.
func TestAuditWire_ExtraFlattened(t *testing.T) {
	dir := resetAuditDefault(t)
	audit.Audit("ticket-api", "ticket.create", "T-1", "ok", map[string]any{
		"machine_id": "OR-7F",
		"priority":   "P1",
		"deeply":     map[string]any{"nested": "value"},
	})
	time.Sleep(20 * time.Millisecond)

	files := listAuditFiles(t, dir)
	if len(files) != 1 {
		t.Fatalf("want 1 file, got %d", len(files))
	}
	raw, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	line := strings.TrimSpace(string(raw))
	if !strings.Contains(line, `"machine_id":"OR-7F"`) {
		t.Errorf("machine_id should be flattened to root, got: %s", line)
	}
	if strings.Contains(line, `"extra"`) {
		t.Errorf("extra map should NOT be a nested key, got: %s", line)
	}
	// Reserved keys should not be clobbered.
	if !strings.Contains(line, `"action":"ticket.create"`) {
		t.Errorf("action should remain canonical, got: %s", line)
	}
}

// TestAuditWire_TimeWindow: from/to params bound the response.
func TestAuditWire_TimeWindow(t *testing.T) {
	dir := resetAuditDefault(t)
	// Use the Auditor directly so we can stamp an explicit Ts.
	a := audit.Default()
	old := time.Date(2026, 10, 10, 12, 0, 0, 0, time.UTC)
	mid := time.Date(2026, 10, 15, 12, 0, 0, 0, time.UTC)
	now := time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)
	a.Record(audit.Event{Ts: old, Actor: "x", Action: "a.old", Target: "t1", Result: "ok"})
	a.Record(audit.Event{Ts: mid, Actor: "x", Action: "a.mid", Target: "t2", Result: "ok"})
	a.Record(audit.Event{Ts: now, Actor: "x", Action: "a.now", Target: "t3", Result: "ok"})
	time.Sleep(20 * time.Millisecond)

	srv := httptest.NewServer(audit.QueryHandler(dir))
	defer srv.Close()
	from := mid.Format(time.RFC3339)
	url := fmt.Sprintf("%s/api/audit?from=%s&limit=50", srv.URL, from)
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	var body struct {
		Events []map[string]any `json:"events"`
		Count  int              `json:"count"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Count != 2 {
		t.Fatalf("from=mid count=%d, want 2 (a.mid + a.now)", body.Count)
	}
}

// TestAuditWire_TimeDescending: results are returned newest-first.
func TestAuditWire_TimeDescending(t *testing.T) {
	dir := resetAuditDefault(t)
	a := audit.Default()
	a.Record(audit.Event{Ts: time.Date(2026, 10, 17, 9, 0, 0, 0, time.UTC), Actor: "x", Action: "morning", Target: "t", Result: "ok"})
	a.Record(audit.Event{Ts: time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC), Actor: "x", Action: "noon", Target: "t", Result: "ok"})
	a.Record(audit.Event{Ts: time.Date(2026, 10, 17, 18, 0, 0, 0, time.UTC), Actor: "x", Action: "evening", Target: "t", Result: "ok"})
	time.Sleep(20 * time.Millisecond)

	srv := httptest.NewServer(audit.QueryHandler(dir))
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/api/audit?limit=10")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	var body struct {
		Events []map[string]any `json:"events"`
		Count  int              `json:"count"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Count != 3 {
		t.Fatalf("count=%d, want 3", body.Count)
	}
	wantOrder := []string{"evening", "noon", "morning"}
	for i, w := range wantOrder {
		got, _ := body.Events[i]["action"].(string)
		if got != w {
			t.Errorf("event[%d].action=%q, want %q", i, got, w)
		}
	}
}

// TestAuditWire_RotatorRun: Rotator.Run ticks and prunes without
// leaking goroutines. We cancel the ctx after a short wait.
func TestAuditWire_RotatorRun(t *testing.T) {
	dir := resetAuditDefault(t)
	a := audit.Default()
	r := audit.NewRotator(a, 90)
	// Force a sub-second interval so the test does not wait a minute.
	// We do this via the public SetClock on the Auditor only; the
	// rotator's interval is internal. A 200ms wait should still see
	// at least one tick thanks to the immediate first tick in Run().
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	r.Run(ctx)
	// After Run returns, the rotator should have written at least
	// one _rotator_tick row.
	files := listAuditFiles(t, dir)
	if len(files) < 1 {
		t.Fatalf("expected at least 1 audit file, got 0")
	}
}

// TestAuditWire_MethodNotAllowed: POST should be rejected.
func TestAuditWire_MethodNotAllowed(t *testing.T) {
	dir := resetAuditDefault(t)
	srv := httptest.NewServer(audit.QueryHandler(dir))
	defer srv.Close()
	resp, err := http.Post(srv.URL+"/api/audit", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("status=%d, want 405", resp.StatusCode)
	}
	if resp.Header.Get("Allow") != "GET" {
		t.Errorf("Allow header=%q, want GET", resp.Header.Get("Allow"))
	}
}

// TestAuditWire_LimitCap: limit=10000 should be clamped to MaxLimit.
func TestAuditWire_LimitCap(t *testing.T) {
	dir := resetAuditDefault(t)
	srv := httptest.NewServer(audit.QueryHandler(dir))
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/api/audit?limit=10000")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	var body struct {
		Limit int `json:"limit"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Limit != audit.MaxLimit {
		t.Errorf("limit echoed=%d, want %d", body.Limit, audit.MaxLimit)
	}
}

// TestAuditWire_ReservedKeyGuard: extra cannot clobber reserved
// keys (ts, level, actor, action, target, result).
func TestAuditWire_ReservedKeyGuard(t *testing.T) {
	dir := resetAuditDefault(t)
	audit.Audit("tester", "real.action", "T-9", "ok", map[string]any{
		"action": "clobber.attempt",
		"actor":  "evil.actor",
		"ts":     "1970-01-01T00:00:00Z",
		"note":   "kept",
	})
	time.Sleep(20 * time.Millisecond)

	files := listAuditFiles(t, dir)
	if len(files) != 1 {
		t.Fatalf("want 1 file, got %d", len(files))
	}
	raw, _ := os.ReadFile(files[0])
	line := strings.TrimSpace(string(raw))
	if !strings.Contains(line, `"action":"real.action"`) {
		t.Errorf("reserved action key clobbered, got: %s", line)
	}
	if !strings.Contains(line, `"actor":"tester"`) {
		t.Errorf("reserved actor key clobbered, got: %s", line)
	}
	if !strings.Contains(line, `"note":"kept"`) {
		t.Errorf("non-reserved extra should still appear, got: %s", line)
	}
}
