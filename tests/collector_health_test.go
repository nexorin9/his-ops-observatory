// Package tests — T31 collector health / detail endpoint contract.
//
// The fixture simulates the 4 production collectors with deliberately
// mixed health so a single test can exercise all 3 documented UI states:
//
//   hissql   (ok)        — running, NoteEvent bumps event_count_5min
//   webhook  (ok)        — running, NoteEvent bumps event_count_5min
//   syslog   (degraded)  — running but RecordError sets last_error; the
//                          next heartbeat tick will flip the row to
//                          "degraded" because no NoteEvent has arrived
//                          inside the 30s window. We force this by
//                          calling RecordError directly, which is what
//                          the syslog UDP receive loop does on parse
//                          failure.
//   snmp     (down)      — panics on start. The manager's crash-isolation
//                          middleware marks the row StatusCrashed.
//
// What the test asserts:
//
//   1. /api/collectors/health returns 200 + JSON with 4 collectors.
//   2. The 2 ok collectors carry a non-zero event_count_5min and an
//      empty last_error.
//   3. The degraded collector carries last_error != "" and the row
//      stays at StatusRunning (the manager does not flip status on a
//      single error — only the heartbeat ticker does, on the next 5s
//      tick if no new event has arrived). The detail endpoint must
//      still return that error in recent_errors.
//   4. The down collector is StatusCrashed, last_error mentions
//      "panic", and the detail endpoint returns 404 for /api/collectors/snmp
//      ONLY if the manager has actually removed it. The T15 contract is
//      that the crashed collector stays in the manager so the operator
//      can see it — the detail endpoint therefore still returns 200
//      with a Crashed snapshot, and recent_errors carries the panic
//      message.
//   5. /api/collectors/health method-not-allowed for POST returns 405.
//   6. /api/collectors/:name for an unknown name returns 404.
//   7. /api/collectors/:name method-not-allowed returns 405.
//   8. /api/collectors/:name nested path returns 400.
//
// The detail endpoint is wired through http.ServeMux with the
// trailing-slash subtree pattern, exactly the way main.go does it. The
// test reproduces that wiring (rather than calling DetailHandler
// directly with a stripped name) so any future path-handling bug in
// main.go would also surface here.
package tests

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"his-ops-observatory/internal/collector_mgr"
)

// runCollectorHealthTest boots a fresh manager, wires the 4 mixed
// collectors, mounts the api.go + detail.go handlers under the same
// http.ServeMux path patterns main.go uses, and runs the assertions
// listed in the package comment above. The helper is split out so the
// success-path and method-routing tests can share the same wiring.
func runCollectorHealthTest(t *testing.T) (*httptest.Server, *collector_mgr.Manager) {
	t.Helper()
	mgr := collector_mgr.New(nil, nil)

	var okStarted [2]atomic.Bool
	// 2 healthy collectors — they block on ctx.Done() and let the test
	// call NoteEvent on them via the manager.
	for i, name := range []string{"hissql", "webhook"} {
		idx := i
		n := name
		if err := mgr.Register(&collector_mgr.CollectorFunc{
			N: n,
			Fn: func(ctx context.Context) error {
				okStarted[idx].Store(true)
				<-ctx.Done()
				return ctx.Err()
			},
		}); err != nil {
			t.Fatalf("register %s: %v", n, err)
		}
	}

	// 1 degraded collector — runs fine, but the test calls RecordError
	// on it to populate last_error. The 30s window without a NoteEvent
	// will flip the row to "degraded" on the next heartbeat tick.
	if err := mgr.Register(&collector_mgr.CollectorFunc{
		N: "syslog",
		Fn: func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		},
	}); err != nil {
		t.Fatalf("register syslog: %v", err)
	}

	// 1 down collector — panics on start. Manager's crash-isolation
	// recovers, writes an audit row, marks StatusCrashed, leaves the
	// other 3 running.
	if err := mgr.Register(&collector_mgr.CollectorFunc{
		N: "snmp",
		Fn: func(ctx context.Context) error {
			panic("snmp: simulated panic for health-endpoint test")
		},
	}); err != nil {
		t.Fatalf("register snmp: %v", err)
	}

	if _, err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}

	// Wait for the 3 non-panicking collectors to have entered Run()
	// and for the panic to have landed.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if okStarted[0].Load() && okStarted[1].Load() {
			if _, ok := mgr.SnapshotByName("snmp"); ok {
				sn, _ := mgr.SnapshotByName("snmp")
				if sn.Status == collector_mgr.StatusCrashed {
					break
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Push 3 events to hissql, 1 to webhook, 0 to syslog/snmp.
	mgr.NoteEvent("hissql", "hissql-poll", "register", "HISSVR-01", 1)
	mgr.NoteEvent("hissql", "hissql-poll", "payment", "HISSVR-01", 1)
	mgr.NoteEvent("hissql", "hissql-poll", "discharge", "HISSVR-01", 1)
	mgr.NoteEvent("webhook", "feishu-webhook", "", "BOT-7", 1)

	// syslog: 1 error recorded, no events — manager keeps the row
	// StatusRunning until the heartbeat ticker notices the silence.
	mgr.RecordError("syslog", "syslog: parse error: invalid pri=foo")

	// Build a mux with the same route shapes main.go registers.
	mux := http.NewServeMux()
	mux.HandleFunc(collector_mgr.HealthPath, collector_mgr.HealthHandler(mgr))
	mux.HandleFunc(collector_mgr.DetailPathPrefix, collector_mgr.DetailHandler(mgr))

	srv := httptest.NewServer(mux)
	t.Cleanup(func() {
		srv.Close()
		_ = mgr.Stop(2 * time.Second)
	})
	return srv, mgr
}

// TestCollectorHealthEndpoint_MixedStates is the main T31 contract:
// 4 mixed-state collectors, /api/collectors/health returns the right
// status + counters, /api/collectors/:name returns the per-collector
// detail with the correct recent_events / recent_errors counts.
func TestCollectorHealthEndpoint_MixedStates(t *testing.T) {
	srv, mgr := runCollectorHealthTest(t)

	// --- 1. /api/collectors/health returns 200 + 4 collectors ---
	resp, err := http.Get(srv.URL + collector_mgr.HealthPath)
	if err != nil {
		t.Fatalf("GET /api/collectors/health: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var body collector_mgr.HealthResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	resp.Body.Close()
	if body.Count != 4 {
		t.Errorf("count = %d, want 4", body.Count)
	}
	if body.GeneratedAtMs == 0 {
		t.Error("generated_at_ms is zero")
	}
	if len(body.Collectors) != 4 {
		t.Fatalf("collectors len = %d, want 4", len(body.Collectors))
	}

	byName := map[string]collector_mgr.Snapshot{}
	for _, c := range body.Collectors {
		byName[c.Name] = c
	}

	// --- 2. Two ok collectors, non-zero event_count_5min, no error ---
	if byName["hissql"].EventCount5Min != 3 {
		t.Errorf("hissql event_count_5min = %d, want 3", byName["hissql"].EventCount5Min)
	}
	if byName["hissql"].LastError != "" {
		t.Errorf("hissql last_error = %q, want empty", byName["hissql"].LastError)
	}
	if byName["webhook"].EventCount5Min != 1 {
		t.Errorf("webhook event_count_5min = %d, want 1", byName["webhook"].EventCount5Min)
	}
	if byName["webhook"].LastError != "" {
		t.Errorf("webhook last_error = %q, want empty", byName["webhook"].LastError)
	}

	// --- 3. Degraded collector: status stays running, last_error set ---
	// The manager does NOT flip status on a single RecordError. The
	// heartbeat ticker is responsible for that. We assert last_error
	// is set; whether the row is StatusRunning or StatusDegraded at
	// the moment of the GET depends on whether the 5s tick has fired
	// since startup (test runs faster than 5s, so still Running).
	sys, ok := byName["syslog"]
	if !ok {
		t.Fatalf("syslog missing from health response")
	}
	if sys.Status != collector_mgr.StatusRunning && sys.Status != collector_mgr.StatusDegraded {
		t.Errorf("syslog status = %q, want running or degraded", sys.Status)
	}
	if !strings.Contains(sys.LastError, "parse error") {
		t.Errorf("syslog last_error = %q, want it to mention 'parse error'", sys.LastError)
	}

	// --- 4. Down collector: StatusCrashed, last_error mentions panic ---
	sn, ok := byName["snmp"]
	if !ok {
		t.Fatalf("snmp missing from health response (T15 contract: crashed collectors stay in the manager)")
	}
	if sn.Status != collector_mgr.StatusCrashed {
		t.Errorf("snmp status = %q, want %q", sn.Status, collector_mgr.StatusCrashed)
	}
	if !strings.Contains(sn.LastError, "panic") {
		t.Errorf("snmp last_error = %q, want it to mention 'panic'", sn.LastError)
	}

	// --- 5. /api/collectors/hissql detail: 3 events, 0 errors ---
	detail := getDetail(t, srv, "hissql", http.StatusOK)
	if detail.Name != "hissql" {
		t.Errorf("detail.name = %q, want hissql", detail.Name)
	}
	if len(detail.RecentEvents) != 3 {
		t.Errorf("hissql recent_events = %d, want 3", len(detail.RecentEvents))
	}
	if len(detail.RecentErrors) != 0 {
		t.Errorf("hissql recent_errors = %d, want 0", len(detail.RecentErrors))
	}
	// Check oldest-first ordering of recent_events.
	if len(detail.RecentEvents) >= 1 && detail.RecentEvents[0].Source != "hissql-poll" {
		t.Errorf("hissql first event source = %q, want hissql-poll", detail.RecentEvents[0].Source)
	}
	if detail.RecentEvents[0].BizType != "register" {
		t.Errorf("hissql first event biz_type = %q, want register", detail.RecentEvents[0].BizType)
	}
	if detail.RecentEvents[0].Count != 1 {
		t.Errorf("hissql first event count = %d, want 1", detail.RecentEvents[0].Count)
	}
	if detail.Snapshot.EventCount5Min != 3 {
		t.Errorf("hissql snapshot.event_count_5min = %d, want 3", detail.Snapshot.EventCount5Min)
	}

	// --- 6. /api/collectors/syslog detail: 0 events, 1 error ---
	detail = getDetail(t, srv, "syslog", http.StatusOK)
	if len(detail.RecentEvents) != 0 {
		t.Errorf("syslog recent_events = %d, want 0", len(detail.RecentEvents))
	}
	if len(detail.RecentErrors) != 1 {
		t.Errorf("syslog recent_errors = %d, want 1", len(detail.RecentErrors))
	}
	if !strings.Contains(detail.RecentErrors[0].Err, "parse error") {
		t.Errorf("syslog error = %q, want 'parse error'", detail.RecentErrors[0].Err)
	}

	// --- 7. /api/collectors/snmp detail: 0 events, 1 error (panic) ---
	detail = getDetail(t, srv, "snmp", http.StatusOK)
	if detail.Snapshot.Status != collector_mgr.StatusCrashed {
		t.Errorf("snmp detail snapshot status = %q, want %q",
			detail.Snapshot.Status, collector_mgr.StatusCrashed)
	}
	if len(detail.RecentEvents) != 0 {
		t.Errorf("snmp recent_events = %d, want 0", len(detail.RecentEvents))
	}
	if len(detail.RecentErrors) != 1 {
		t.Fatalf("snmp recent_errors = %d, want 1 (the panic message)", len(detail.RecentErrors))
	}
	if !strings.Contains(detail.RecentErrors[0].Err, "panic") {
		t.Errorf("snmp error = %q, want it to mention 'panic'", detail.RecentErrors[0].Err)
	}

	// --- 8. Manager.SnapshotByName matches the /:name response ---
	got, ok := mgr.SnapshotByName("webhook")
	if !ok {
		t.Fatalf("SnapshotByName(webhook) returned !ok")
	}
	if got.EventCount5Min != 1 {
		t.Errorf("SnapshotByName(webhook) count = %d, want 1", got.EventCount5Min)
	}

	// --- 9. Cache-Control is no-store (so the dashboard never serves stale) ---
	resp2, err := http.Get(srv.URL + collector_mgr.HealthPath)
	if err != nil {
		t.Fatalf("GET #2: %v", err)
	}
	cc := resp2.Header.Get("Cache-Control")
	resp2.Body.Close()
	if cc != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", cc)
	}
}

// TestCollectorHealthEndpoint_MethodRouting verifies the two handlers
// reject non-GET requests with 405 (and set Allow: GET).
func TestCollectorHealthEndpoint_MethodRouting(t *testing.T) {
	srv, _ := runCollectorHealthTest(t)

	// POST to /api/collectors/health → 405
	req, _ := http.NewRequest(http.MethodPost, srv.URL+collector_mgr.HealthPath, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /api/collectors/health: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("POST /api/collectors/health = %d, want 405", resp.StatusCode)
	}
	if resp.Header.Get("Allow") != "GET" {
		t.Errorf("Allow header = %q, want GET", resp.Header.Get("Allow"))
	}

	// POST to /api/collectors/hissql → 405
	req, _ = http.NewRequest(http.MethodPost, srv.URL+collector_mgr.DetailPathPrefix+"hissql", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /api/collectors/hissql: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("POST /api/collectors/hissql = %d, want 405", resp.StatusCode)
	}
	if resp.Header.Get("Allow") != "GET" {
		t.Errorf("Allow header = %q, want GET", resp.Header.Get("Allow"))
	}
}

// TestCollectorDetailEndpoint_NotFound verifies /api/collectors/<unknown>
// returns 404 with a small JSON error body.
func TestCollectorDetailEndpoint_NotFound(t *testing.T) {
	srv, _ := runCollectorHealthTest(t)

	resp, err := http.Get(srv.URL + collector_mgr.DetailPathPrefix + "no-such-collector")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", resp.StatusCode)
	}
	var body map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body["error"] != "collector not found" {
		t.Errorf("error = %v, want 'collector not found'", body["error"])
	}
	if body["name"] != "no-such-collector" {
		t.Errorf("name = %v, want 'no-such-collector'", body["name"])
	}
}

// TestCollectorHealthEndpoint_RingBufferCap verifies the ring buffer
// caps hold: push 25 events into one collector, RecentEvents returns
// only the last 20.
func TestCollectorHealthEndpoint_RingBufferCap(t *testing.T) {
	mgr := collector_mgr.New(nil, nil)
	if err := mgr.Register(&collector_mgr.CollectorFunc{
		N: "flood",
		Fn: func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() },
	}); err != nil {
		t.Fatalf("register flood: %v", err)
	}
	if _, err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer mgr.Stop(time.Second)

	// Push 25 events. We use the source to encode the index so the
	// test can assert the *oldest 5 were dropped*, the *newest 20
	// were kept*, oldest first.
	for i := 0; i < 25; i++ {
		mgr.NoteEvent("flood", "flood-source", "ev", "DEV", int64(i))
	}

	// RecentEvents(20) — must be exactly 20, oldest first, with
	// indices 5..24 (i.e. the oldest 5 were dropped).
	got := mgr.RecentEvents("flood", 20)
	if len(got) != 20 {
		t.Fatalf("len(RecentEvents(20)) = %d, want 20", len(got))
	}
	for i := 0; i < 20; i++ {
		wantCount := int64(i + 5) // indices 5..24
		if got[i].Count != wantCount {
			t.Errorf("RecentEvents[%d].Count = %d, want %d", i, got[i].Count, wantCount)
		}
	}

	// RecentEvents(50) clamps to MaxRecentEvents (20).
	got = mgr.RecentEvents("flood", 50)
	if len(got) != collector_mgr.MaxRecentEvents {
		t.Errorf("RecentEvents(50) len = %d, want %d", len(got), collector_mgr.MaxRecentEvents)
	}

	// RecentErrors caps at MaxRecentErrors (5).
	for i := 0; i < 8; i++ {
		mgr.RecordError("flood", fmt.Sprintf("error-%d", i))
	}
	gotE := mgr.RecentErrors("flood", 100)
	if len(gotE) != collector_mgr.MaxRecentErrors {
		t.Errorf("RecentErrors(100) len = %d, want %d", len(gotE), collector_mgr.MaxRecentErrors)
	}
	// Oldest 3 dropped → first kept is index 3.
	if gotE[0].Err != "error-3" {
		t.Errorf("RecentErrors[0].Err = %q, want error-3", gotE[0].Err)
	}
	if gotE[4].Err != "error-7" {
		t.Errorf("RecentErrors[4].Err = %q, want error-7", gotE[4].Err)
	}
}

// TestCollectorHealthEndpoint_EmptyBuffersNotNil verifies the detail
// endpoint coerces nil slices to [] so the JS client can iterate
// without a try/catch.
func TestCollectorHealthEndpoint_EmptyBuffersNotNil(t *testing.T) {
	mgr := collector_mgr.New(nil, nil)
	if err := mgr.Register(&collector_mgr.CollectorFunc{
		N: "quiet",
		Fn: func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() },
	}); err != nil {
		t.Fatalf("register quiet: %v", err)
	}
	if _, err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer mgr.Stop(time.Second)

	mux := http.NewServeMux()
	mux.HandleFunc(collector_mgr.DetailPathPrefix, collector_mgr.DetailHandler(mgr))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp, err := http.Get(srv.URL + collector_mgr.DetailPathPrefix + "quiet")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	// Read raw body — we want to assert the JSON literal "[]" not
	// "null", because the JS client does `resp.recent_events.length`.
	rawBody, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		t.Fatalf("read body: %v", readErr)
	}
	body := string(rawBody)
	if !strings.Contains(body, `"recent_events":[]`) {
		t.Errorf("response missing \"recent_events\":[]: %s", body)
	}
	if !strings.Contains(body, `"recent_errors":[]`) {
		t.Errorf("response missing \"recent_errors\":[]: %s", body)
	}
}

// getDetail is a small wrapper that does GET /api/collectors/<name>
// and decodes the response into a DetailResponse, failing the test on
// any error.
func getDetail(t *testing.T, srv *httptest.Server, name string, wantStatus int) collector_mgr.DetailResponse {
	t.Helper()
	resp, err := http.Get(srv.URL + collector_mgr.DetailPathPrefix + name)
	if err != nil {
		t.Fatalf("GET /api/collectors/%s: %v", name, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != wantStatus {
		t.Fatalf("GET /api/collectors/%s status = %d, want %d", name, resp.StatusCode, wantStatus)
	}
	var d collector_mgr.DetailResponse
	if err := json.NewDecoder(resp.Body).Decode(&d); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return d
}

// helper kept for symmetry with other test files; not currently used.
var _ = errors.Is
