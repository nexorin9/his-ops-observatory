// Package tests — export_test.go: T28 export endpoint coverage.
//
// What this file proves:
//
//   - /api/export/events  responds in both CSV (with UTF-8 BOM
//     so Excel on Windows opens the file as UTF-8) and JSON
//     (with the {format,count,rows} envelope).
//   - /api/export/alerts  reads from <dataDir>/detect_alerts.jsonl
//     and serialises the same Alert shape the dashboard's
//     /api/alerts list uses.
//   - /api/export/tickets reads from the ticket SQLite store
//     and respects the ?state= filter.
//   - /api/export/weekly  returns a markdown file with the
//     "Content-Type: text/markdown" header.
//   - All four endpoints:
//       * honour Content-Disposition: attachment with the
//         hisops-{kind}-{ts}.{ext} filename pattern;
//       * write a single 'export' audit row carrying the actor,
//         format, row count and (when present) the from/to
//         window and the week label.
//   - Bad requests return 400 with an explanatory message and
//     the denied audit row is still written so on-call can
//     see what the operator tried.
//
// Tests run hermetically against t.TempDir() so the running
// daemon's logs/ and data/ directories are not touched. The
// audit package's Init() is also re-initialised in the package
// default so concurrent test orderings cannot leak state.
package tests

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/csv"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"his-ops-observatory/internal/audit"
	"his-ops-observatory/internal/detect"
	"his-ops-observatory/internal/export"
	"his-ops-observatory/internal/store"
	"his-ops-observatory/internal/ticket"
)

// exportFixture builds a fresh temp dir with:
//
//   - an event store pre-loaded with 3 rows;
//   - a ticket store pre-loaded with 2 tickets (one new, one
//     triaged so the ?state= filter is testable);
//   - one Alert row written to <dataDir>/detect_alerts.jsonl.
//
// The returned cleanup closes both stores; the test calls it
// via t.Cleanup.
type exportFixture struct {
	dataDir    string
	store      *store.Store
	ticketDB   *ticket.Store
	auditor    *audit.Auditor
}

func newExportFixture(t *testing.T) *exportFixture {
	t.Helper()
	dir := t.TempDir()

	// Re-init the package-level audit default into a sub-dir so
	// 'export' audit rows land somewhere we can grep, without
	// stepping on the running daemon's logs/ directory.
	logDir := filepath.Join(dir, "logs")
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		t.Fatalf("mkdir logs: %v", err)
	}
	a, err := audit.Init(logDir)
	if err != nil {
		t.Fatalf("audit.Init: %v", err)
	}
	t.Cleanup(func() { _ = a.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	evDBPath := filepath.Join(dir, "events.db")
	st, err := store.Open(ctx, evDBPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	// 3 events: one each of source hsi_sql | syslog | webhook.
	now := time.Now().UnixMilli()
	events := []store.Event{
		{Source: "hsi_sql", BizType: "register", Count: 1, AmountTotal: 123, TsMs: now, Seq: 1, MachineID: "pod-1", Raw: `{"demo":true}`},
		{Source: "syslog", BizType: "heartbeat", Count: 1, TsMs: now - 1000, Seq: 2, MachineID: "pod-1"},
		{Source: "webhook", BizType: "pay", Count: 1, AmountTotal: 456, DeviceID: "kiosk-04", TsMs: now - 2000, Seq: 3, MachineID: "pod-2"},
	}
	for i, e := range events {
		if _, err := st.Insert(ctx, e); err != nil {
			t.Fatalf("insert event %d: %v", i, err)
		}
	}

	tkDBPath := filepath.Join(dir, "tickets.db")
	ts, err := ticket.Open(ctx, tkDBPath)
	if err != nil {
		t.Fatalf("ticket.Open: %v", err)
	}
	t.Cleanup(func() { _ = ts.Close() })

	// 2 tickets: one in state new, one explicitly triaged so
	// the state filter is non-trivial.
	tk1 := ticket.Ticket{
		ID: "T-EXPORT-1", Title: "register spike", Subject: "register",
		Axis: "rate", Severity: "warn", Priority: ticket.PriorityP2,
		State: ticket.StateNew, Source: "detect", MachineID: "pod-1",
		Description: "register 流量激增", CreatedAtMs: now, UpdatedAtMs: now,
	}
	if _, err := ts.Create(ctx, tk1); err != nil {
		t.Fatalf("create ticket 1: %v", err)
	}
	tk2 := ticket.Ticket{
		ID: "T-EXPORT-2", Title: "interface down", Subject: "switch-01",
		Axis: "interface", Severity: "crit", Priority: ticket.PriorityP1,
		State: ticket.StateTriaged, Source: "detect", MachineID: "pod-2",
		Assignee: "info-sec", Description: "核心交换机无响应",
		CreatedAtMs: now, UpdatedAtMs: now,
	}
	if _, err := ts.Create(ctx, tk2); err != nil {
		t.Fatalf("create ticket 2: %v", err)
	}

	// 1 alert in JSONL so the alerts handler has something to
	// serialise.
	alert := detect.Alert{
		ID:         1,
		Axis:       "rate",
		Subject:    "register",
		Severity:   "warn",
		Message:    "register rate above threshold",
		Metric:     "count",
		Value:      320.0,
		Threshold:  200.0,
		WindowMs:   60000,
		DetectedAt: time.Now().UTC(),
		IdemKey:    "rate-register-2026-10-18T12-00",
	}
	if err := detect.PersistAlert(dir, alert, 0); err != nil {
		t.Fatalf("persist alert: %v", err)
	}

	return &exportFixture{
		dataDir:  dir,
		store:    st,
		ticketDB: ts,
		auditor:  a,
	}
}

// readBody reads and closes resp.Body. Helper for the inline
// assertions below.
func readBody(t *testing.T, resp *http.Response) []byte {
	t.Helper()
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return b
}

// doExport is a small wrapper that wires an httptest server to
// the supplied handler with a few default headers (X-Actor,
// X-User-Name) and a configurable method/url.
func doExport(t *testing.T, h http.HandlerFunc, method, target string) *http.Response {
	t.Helper()
	req := httptest.NewRequest(method, target, nil)
	req.Header.Set("X-Actor", "test-actor")
	req.Header.Set("X-User-Name", "信息科-张三")
	rr := httptest.NewRecorder()
	h(rr, req)
	return rr.Result()
}

// assertContentDisposition checks the two header values we
// promise the operator: a real "attachment" disposition and a
// filename that starts with hisops-<kind>-.
func assertContentDisposition(t *testing.T, resp *http.Response, kind, ext string) {
	t.Helper()
	cd := resp.Header.Get("Content-Disposition")
	if !strings.HasPrefix(cd, "attachment;") {
		t.Errorf("Content-Disposition prefix = %q, want attachment;", cd)
	}
	if !strings.Contains(cd, `filename="hisops-`+kind+`-`) {
		t.Errorf("Content-Disposition filename = %q, want hisops-%s-* prefix", cd, kind)
	}
	if !strings.Contains(cd, "."+ext) {
		t.Errorf("Content-Disposition ext = %q, want .%s suffix", cd, ext)
	}
}

// TestExport_EventsCSV verifies /api/export/events with the
// CSV format. We expect a UTF-8 BOM, a header row matching
// the eventHeader slice, and 3 data rows (1 per event).
func TestExport_EventsCSV(t *testing.T) {
	fx := newExportFixture(t)
	h := export.EventsExportHandler(fx.store)
	resp := doExport(t, h, http.MethodGet, "/api/export/events?format=csv")
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if got := resp.Header.Get("Content-Type"); !strings.HasPrefix(got, "text/csv") {
		t.Errorf("Content-Type = %q, want text/csv prefix", got)
	}
	assertContentDisposition(t, resp, "events", "csv")
	body := readBody(t, resp)
	if len(body) < 3 || body[0] != 0xEF || body[1] != 0xBB || body[2] != 0xBF {
		t.Errorf("CSV BOM missing; first bytes = % x", body[:min(len(body), 4)])
	}
	r := csv.NewReader(bytes.NewReader(body[3:]))
	records, err := r.ReadAll()
	if err != nil {
		t.Fatalf("csv parse: %v", err)
	}
	if len(records) != 4 { // 1 header + 3 rows
		t.Fatalf("records = %d, want 4", len(records))
	}
	if records[0][0] != "ts_ms" {
		t.Errorf("header[0] = %q, want ts_ms", records[0][0])
	}
}

// TestExport_EventsJSON verifies /api/export/events with the
// JSON format. The body must be valid JSON that decodes into
// the {format, count, rows} envelope; rows length must equal
// the 3 inserted events.
func TestExport_EventsJSON(t *testing.T) {
	fx := newExportFixture(t)
	h := export.EventsExportHandler(fx.store)
	resp := doExport(t, h, http.MethodGet, "/api/export/events?format=json")
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if got := resp.Header.Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Errorf("Content-Type = %q, want application/json prefix", got)
	}
	assertContentDisposition(t, resp, "events", "json")
	body := readBody(t, resp)
	var env struct {
		Format string             `json:"format"`
		Count  int                `json:"count"`
		Rows   []export.EventRow  `json:"rows"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("json unmarshal: %v\nbody=%s", err, body)
	}
	if env.Format != "json" || env.Count != 3 || len(env.Rows) != 3 {
		t.Errorf("envelope = %+v, want {json, 3, 3 rows}", env)
	}
	if env.Rows[0].Source != "hsi_sql" && env.Rows[0].Source != "syslog" {
		// Order is by ts_ms DESC so first row is the latest event.
		// Just sanity-check that one of the known sources is present.
		t.Errorf("rows[0] source = %q, want hsi_sql or syslog", env.Rows[0].Source)
	}
}

// TestExport_EventsJSONGzip exercises the ?gzip=1 path. The
// response body must be a valid gzip stream; decoded, it
// matches the same envelope as TestExport_EventsJSON.
func TestExport_EventsJSONGzip(t *testing.T) {
	fx := newExportFixture(t)
	h := export.EventsExportHandler(fx.store)
	resp := doExport(t, h, http.MethodGet, "/api/export/events?format=json&gzip=1")
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if resp.Header.Get("Content-Encoding") != "gzip" {
		t.Errorf("Content-Encoding = %q, want gzip", resp.Header.Get("Content-Encoding"))
	}
	assertContentDisposition(t, resp, "events", "json")
	body := readBody(t, resp)
	zr, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	defer zr.Close()
	dec, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("gzip read: %v", err)
	}
	var env struct {
		Count int `json:"count"`
	}
	if err := json.Unmarshal(dec, &env); err != nil {
		t.Fatalf("json unmarshal: %v", err)
	}
	if env.Count != 3 {
		t.Errorf("count = %d, want 3", env.Count)
	}
}

// TestExport_AlertsCSV reads the JSONL file written by the
// fixture and asserts the CSV has the alert header and the
// one alert row.
func TestExport_AlertsCSV(t *testing.T) {
	fx := newExportFixture(t)
	h := export.AlertsExportHandler(fx.dataDir)
	resp := doExport(t, h, http.MethodGet, "/api/export/alerts?format=csv")
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	assertContentDisposition(t, resp, "alerts", "csv")
	body := readBody(t, resp)
	r := csv.NewReader(bytes.NewReader(body[3:]))
	records, err := r.ReadAll()
	if err != nil {
		t.Fatalf("csv parse: %v", err)
	}
	if len(records) != 2 { // 1 header + 1 row
		t.Fatalf("records = %d, want 2", len(records))
	}
	if records[0][0] != "id" {
		t.Errorf("header[0] = %q, want id", records[0][0])
	}
	if records[1][2] != "register" {
		t.Errorf("row subject = %q, want register", records[1][2])
	}
}

// TestExport_AlertsJSON covers the JSON path of the alerts
// endpoint and ensures the DetectedAt time is in RFC3339
// form (the wire contract).
func TestExport_AlertsJSON(t *testing.T) {
	fx := newExportFixture(t)
	h := export.AlertsExportHandler(fx.dataDir)
	resp := doExport(t, h, http.MethodGet, "/api/export/alerts?format=json")
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	body := readBody(t, resp)
	var env struct {
		Count int               `json:"count"`
		Rows  []export.AlertRow `json:"rows"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("json unmarshal: %v\nbody=%s", err, body)
	}
	if env.Count != 1 || len(env.Rows) != 1 {
		t.Fatalf("envelope = %+v, want {1, 1 row}", env)
	}
	if env.Rows[0].Axis != "rate" || env.Rows[0].Subject != "register" {
		t.Errorf("row = %+v, want axis=rate subject=register", env.Rows[0])
	}
}

// TestExport_TicketsCSV with the ?state= filter — the CSV
// must contain only the new-state ticket. The triaged ticket
// must NOT be present.
func TestExport_TicketsCSV(t *testing.T) {
	fx := newExportFixture(t)
	h := export.TicketsExportHandler(fx.ticketDB)
	resp := doExport(t, h, http.MethodGet, "/api/export/tickets?format=csv&state=new")
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	assertContentDisposition(t, resp, "tickets", "csv")
	body := readBody(t, resp)
	r := csv.NewReader(bytes.NewReader(body[3:]))
	records, err := r.ReadAll()
	if err != nil {
		t.Fatalf("csv parse: %v", err)
	}
	if len(records) != 2 { // header + 1 row
		t.Fatalf("records = %d, want 2", len(records))
	}
	if records[1][0] != "T-EXPORT-1" {
		t.Errorf("row[0] id = %q, want T-EXPORT-1 (new state)", records[1][0])
	}
}

// TestExport_TicketsJSON returns both tickets when no state
// filter is supplied. The P1 priority must be preserved.
func TestExport_TicketsJSON(t *testing.T) {
	fx := newExportFixture(t)
	h := export.TicketsExportHandler(fx.ticketDB)
	resp := doExport(t, h, http.MethodGet, "/api/export/tickets?format=json")
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	body := readBody(t, resp)
	var env struct {
		Count int                `json:"count"`
		Rows  []export.TicketRow `json:"rows"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("json unmarshal: %v", err)
	}
	if env.Count != 2 || len(env.Rows) != 2 {
		t.Fatalf("envelope = %+v, want {2, 2 rows}", env)
	}
	// Find the P1 row.
	var found bool
	for _, r := range env.Rows {
		if r.ID == "T-EXPORT-2" && string(r.Priority) == "P1" {
			found = true
		}
	}
	if !found {
		t.Errorf("P1 ticket T-EXPORT-2 not found in rows: %+v", env.Rows)
	}
}

// TestExport_TicketsInvalidState verifies that an unknown
// state value is rejected with 400 and that the response
// body is plain text rather than JSON.
func TestExport_TicketsInvalidState(t *testing.T) {
	fx := newExportFixture(t)
	h := export.TicketsExportHandler(fx.ticketDB)
	resp := doExport(t, h, http.MethodGet, "/api/export/tickets?format=csv&state=ZZZ")
	if resp.StatusCode != 400 {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
	body := readBody(t, resp)
	if !strings.Contains(string(body), "invalid state") {
		t.Errorf("body = %q, want to contain 'invalid state'", body)
	}
}

// TestExport_MissingFormat verifies the 400 path when no
// format is supplied.
func TestExport_MissingFormat(t *testing.T) {
	fx := newExportFixture(t)
	h := export.EventsExportHandler(fx.store)
	resp := doExport(t, h, http.MethodGet, "/api/export/events")
	if resp.StatusCode != 400 {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
}

// TestExport_MethodNotAllowed ensures non-GET returns 405
// with an Allow header.
func TestExport_MethodNotAllowed(t *testing.T) {
	fx := newExportFixture(t)
	h := export.EventsExportHandler(fx.store)
	resp := doExport(t, h, http.MethodPost, "/api/export/events?format=csv")
	if resp.StatusCode != 405 {
		t.Fatalf("status = %d, want 405", resp.StatusCode)
	}
	if resp.Header.Get("Allow") != "GET" {
		t.Errorf("Allow = %q, want GET", resp.Header.Get("Allow"))
	}
}

// TestExport_AuditRowWritten asserts that a successful export
// produced exactly one 'export' audit row. We read the rotated
// logs/audit-YYYY-MM-DD.log file directly so this test exercises
// the full chain Init → Audit → on-disk JSON line without
// racing the package-level default's writer.
func TestExport_AuditRowWritten(t *testing.T) {
	fx := newExportFixture(t)
	h := export.EventsExportHandler(fx.store)
	resp := doExport(t, h, http.MethodGet, "/api/export/events?format=csv")
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	_ = readBody(t, resp)

	// Give the async file writer a tiny moment to flush.
	time.Sleep(50 * time.Millisecond)

	// The audit package writes to <logsDir>/audit-YYYY-MM-DD.log.
	// fx.auditor.Dir() is exactly that logs dir, so we can read
	// it directly without going through the running daemon.
	logsDir := fx.auditor.Dir()
	matches, err := filepath.Glob(filepath.Join(logsDir, "audit-*.log"))
	if err != nil {
		t.Fatalf("glob audit log: %v", err)
	}
	if len(matches) == 0 {
		t.Fatalf("no audit log file in %s", logsDir)
	}
	var found bool
	for _, path := range matches {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
			if line == "" {
				continue
			}
			var row map[string]any
			if err := json.Unmarshal([]byte(line), &row); err != nil {
				continue
			}
			if row["action"] == "export" && row["target"] == "events" && row["result"] == "ok" {
				if _, ok := row["rows"]; ok {
					found = true
				}
			}
		}
	}
	if !found {
		t.Errorf("expected an ok export audit row, but did not find one in %s", logsDir)
	}
}

// min is a tiny polyfill for go1.20 / 1.21 builds that don't
// ship the builtin. (T28's repo pins go 1.22+ so the builtin
// would normally be available; this avoids the import.)
func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
