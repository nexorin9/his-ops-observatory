// Package query — handlers_test.go: T25 query API surface tests.
//
// The four /api/{events,alerts,tickets,incidents} handlers share
// three contracts that we want to lock down here so a future
// refactor of the filters or the time parser can't silently
// regress the dashboard:
//
//  1. Filter contract — each filter is independent; combining
//     filters narrows (does not widen) the result set.
//  2. Time contract   — RFC3339 and YYYY-MM-DD forms both work,
//     and an unparseable value returns 400 (not 500).
//  3. Pagination contract — limit + offset return the requested
//     page, and a missing/zero limit falls back to the handler's
//     default.
//
// The test fixture writes 5 events / 3 alerts / 4 tickets / 2
// incidents into fresh SQLite / JSONL files under a per-test
// t.TempDir(), so each test is hermetic and parallel-safe.
package query

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"his-ops-observatory/internal/correlation"
	"his-ops-observatory/internal/detect"
	"his-ops-observatory/internal/store"
	"his-ops-observatory/internal/ticket"
)

// ---------------------------------------------------------------------------
// shared fixture
// ---------------------------------------------------------------------------

// queryFixture builds a per-test directory with a fresh SQLite
// event store, ticket store, correlation engine, and an
// alerts.jsonl file. Cleanup is automatic via t.TempDir().
type queryFixture struct {
	t           *testing.T
	dataDir     string
	store       *store.Store
	ticketStore *ticket.Store
	corrEngine  *correlation.Engine
	now         int64 // baseline UnixMilli, deterministic
}

func newQueryFixture(t *testing.T) *queryFixture {
	t.Helper()
	dir := t.TempDir()
	now := time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC).UnixMilli()
	ctx := context.Background()

	// Event store — 5 events spread across 5 minutes, all on host-A.
	st, err := store.Open(ctx, filepath.Join(dir, "hisops.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	for i := 0; i < 5; i++ {
		_, err := st.Insert(ctx, store.Event{
			Source:      pickSource(i),
			BizType:     "register",
			Count:       int64(i + 1),
			AmountTotal: int64(100 * (i + 1)),
			DeviceID:    fmt.Sprintf("dev-%d", i),
			TsMs:        now + int64(i)*60_000,
			Seq:         int64(i + 1),
			MachineID:   "host-A",
			Raw:         fmt.Sprintf(`{"i":%d}`, i),
		})
		if err != nil {
			t.Fatalf("insert event %d: %v", i, err)
		}
	}

	// Ticket store — 4 tickets across multiple states and assignees.
	ts, err := ticket.Open(ctx, filepath.Join(dir, "tickets.db"))
	if err != nil {
		t.Fatalf("open ticket store: %v", err)
	}
	t.Cleanup(func() { _ = ts.Close() })
	ticketIDs := make([]string, 0, 4)
	priorities := []ticket.Priority{ticket.PriorityP1, ticket.PriorityP2, ticket.PriorityP2, ticket.PriorityP3}
	assignees := []string{"ops", "ops", "wang", "li"}
	severities := []string{"crit", "warn", "warn", "info"}
	for i := 0; i < 4; i++ {
		created, err := ts.Create(ctx, ticket.Ticket{
			ID:        fmt.Sprintf("T-FIX-%04d", i+1),
			Title:     fmt.Sprintf("ticket-%d", i),
			Subject:   fmt.Sprintf("subj-%d", i),
			Axis:      "channel",
			Severity:  severities[i],
			Priority:  priorities[i],
			Source:    "manual",
			Assignee:  assignees[i],
			MachineID: "host-A",
		})
		if err != nil {
			t.Fatalf("create ticket %d: %v", i, err)
		}
		ticketIDs = append(ticketIDs, created.ID)
	}
	// Advance ticket 0 to triaged.
	if _, err := ts.Transition(ctx, ticketIDs[0], ticket.StateTriaged, "ops", "triage", false, nil); err != nil {
		t.Fatalf("transition 0: %v", err)
	}
	// Advance ticket 1 to triaged then dispatched (with confirm).
	if _, err := ts.Transition(ctx, ticketIDs[1], ticket.StateTriaged, "ops", "triage", false, nil); err != nil {
		t.Fatalf("transition 1a: %v", err)
	}
	if _, err := ts.Transition(ctx, ticketIDs[1], ticket.StateDispatched, "ops", "go", true, nil); err != nil {
		t.Fatalf("transition 1b: %v", err)
	}

	// Alerts JSONL — 3 alerts, different severities/axes.
	alerts := []detect.Alert{
		{DetectedAt: time.UnixMilli(now).UTC(), Severity: "crit", Axis: "channel", Subject: "sig-crit", Message: "first", IdemKey: "k-crit"},
		{DetectedAt: time.UnixMilli(now + 60_000).UTC(), Severity: "warn", Axis: "interface", Subject: "sig-warn", Message: "second", IdemKey: "k-warn"},
		{DetectedAt: time.UnixMilli(now + 120_000).UTC(), Severity: "info", Axis: "rate", Subject: "sig-info", Message: "third", IdemKey: "k-info"},
	}
	alertsPath := filepath.Join(dir, "detect_alerts.jsonl")
	f, err := os.Create(alertsPath)
	if err != nil {
		t.Fatalf("create alerts: %v", err)
	}
	enc := json.NewEncoder(f)
	for _, a := range alerts {
		if err := enc.Encode(a); err != nil {
			t.Fatalf("encode alert: %v", err)
		}
	}
	_ = f.Close()

	// Correlation engine — fresh, no incidents in this test.
	corr, err := correlation.NewEngine(correlation.EngineConfig{
		DBPath:     filepath.Join(dir, "incidents.db"),
		WindowMs:   300_000,
		CooldownMs: 60_000,
		MaxBuffered: 64,
		OnIncident: func(inc correlation.Incident) {},
	})
	if err != nil {
		t.Fatalf("corr engine: %v", err)
	}
	t.Cleanup(func() { _ = corr.Close() })

	return &queryFixture{
		t:           t,
		dataDir:     dir,
		store:       st,
		ticketStore: ts,
		corrEngine:  corr,
		now:         now,
	}
}

func pickSource(i int) string {
	sources := []string{"his-sql", "syslog", "snmp", "webhook", "imap"}
	return sources[i%len(sources)]
}

// doGet fires a GET against handler and decodes JSON.
func doGet(t *testing.T, h http.HandlerFunc, query url.Values) (int, map[string]any) {
	t.Helper()
	u := "/api/test"
	if query != nil {
		u += "?" + query.Encode()
	}
	req := httptest.NewRequest(http.MethodGet, u, nil)
	rr := httptest.NewRecorder()
	h(rr, req)
	body := rr.Body.String()
	if rr.Code != http.StatusOK {
		return rr.Code, map[string]any{"_raw": body}
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatalf("decode body: %v (raw=%q)", err, body)
	}
	return rr.Code, out
}

// ---------------------------------------------------------------------------
// /api/events
// ---------------------------------------------------------------------------

func TestQueryAPI_Events_FilterBySource(t *testing.T) {
	fx := newQueryFixture(t)
	h := EventsHandler(fx.store)
	code, body := doGet(t, h, url.Values{"source": {"his-sql"}})
	if code != http.StatusOK {
		t.Fatalf("status=%d body=%v", code, body)
	}
	events, _ := body["events"].([]any)
	if len(events) != 1 {
		// 5 events at i%5: i=0=his-sql, i=1=syslog, i=2=snmp, i=3=webhook, i=4=imap.
		// Exactly 1 row matches "his-sql".
		t.Fatalf("expected 1 his-sql event, got %d", len(events))
	}
}

func TestQueryAPI_Events_TimeRangeYMD(t *testing.T) {
	fx := newQueryFixture(t)
	h := EventsHandler(fx.store)
	// YMD form is parsed as 00:00:00 UTC of that day. Use a window
	// that covers the fixture events at 12:00..12:04 UTC by going
	// from day-1 00:00 to day+1 00:00. The handler does not
	// auto-extend the upper bound to end-of-day — that's a
	// dashboard-level decision, not a query-API one.
	q := url.Values{
		"from": {"2026-10-16"},
		"to":   {"2026-10-18"},
	}
	code, body := doGet(t, h, q)
	if code != http.StatusOK {
		t.Fatalf("status=%d body=%v", code, body)
	}
	events, _ := body["events"].([]any)
	if len(events) != 5 {
		t.Fatalf("expected 5 events in YMD window, got %d", len(events))
	}
}

func TestQueryAPI_Events_TimeRangeRFC3339(t *testing.T) {
	fx := newQueryFixture(t)
	h := EventsHandler(fx.store)
	q := url.Values{
		"from": {"2026-10-17T12:01:00Z"},
		"to":   {"2026-10-17T12:03:00Z"},
	}
	code, body := doGet(t, h, q)
	if code != http.StatusOK {
		t.Fatalf("status=%d body=%v", code, body)
	}
	events, _ := body["events"].([]any)
	// Events at +1m, +2m, +3m -> 3 events inclusive.
	if len(events) != 3 {
		t.Fatalf("expected 3 events in 12:01..12:03 window, got %d", len(events))
	}
}

func TestQueryAPI_Events_InvalidTimeReturns400(t *testing.T) {
	fx := newQueryFixture(t)
	h := EventsHandler(fx.store)
	req := httptest.NewRequest(http.MethodGet, "/api/test?from=not-a-date", nil)
	rr := httptest.NewRecorder()
	h(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid time, got %d", rr.Code)
	}
}

func TestQueryAPI_Events_Pagination(t *testing.T) {
	fx := newQueryFixture(t)
	h := EventsHandler(fx.store)
	// page 1
	_, body1 := doGet(t, h, url.Values{"limit": {"2"}, "offset": {"0"}})
	page1, _ := body1["events"].([]any)
	if len(page1) != 2 {
		t.Fatalf("page1 expected 2 events, got %d", len(page1))
	}
	// page 2
	_, body2 := doGet(t, h, url.Values{"limit": {"2"}, "offset": {"2"}})
	page2, _ := body2["events"].([]any)
	if len(page2) != 2 {
		t.Fatalf("page2 expected 2 events, got %d", len(page2))
	}
	// page 3 (tail)
	_, body3 := doGet(t, h, url.Values{"limit": {"2"}, "offset": {"4"}})
	page3, _ := body3["events"].([]any)
	if len(page3) != 1 {
		t.Fatalf("page3 expected 1 event, got %d", len(page3))
	}
	if body1["limit"] != float64(2) {
		t.Fatalf("page1 limit echo: %v", body1["limit"])
	}
	if body2["offset"] != float64(2) {
		t.Fatalf("page2 offset echo: %v", body2["offset"])
	}
}

func TestQueryAPI_Events_MachineIDFilter(t *testing.T) {
	fx := newQueryFixture(t)
	h := EventsHandler(fx.store)
	code, body := doGet(t, h, url.Values{"machine_id": {"host-A"}})
	if code != http.StatusOK {
		t.Fatalf("status=%d body=%v", code, body)
	}
	events, _ := body["events"].([]any)
	if len(events) != 5 {
		t.Fatalf("expected 5 events for host-A, got %d", len(events))
	}
}

// ---------------------------------------------------------------------------
// /api/alerts
// ---------------------------------------------------------------------------

func TestQueryAPI_Alerts_SeverityFilter(t *testing.T) {
	fx := newQueryFixture(t)
	h := AlertsHandler(fx.dataDir)
	code, body := doGet(t, h, url.Values{"severity": {"crit"}})
	if code != http.StatusOK {
		t.Fatalf("status=%d body=%v", code, body)
	}
	alerts, _ := body["alerts"].([]any)
	if len(alerts) != 1 {
		t.Fatalf("expected 1 crit alert, got %d", len(alerts))
	}
}

func TestQueryAPI_Alerts_AxisFilter(t *testing.T) {
	fx := newQueryFixture(t)
	h := AlertsHandler(fx.dataDir)
	code, body := doGet(t, h, url.Values{"axis": {"interface"}})
	if code != http.StatusOK {
		t.Fatalf("status=%d body=%v", code, body)
	}
	alerts, _ := body["alerts"].([]any)
	if len(alerts) != 1 {
		t.Fatalf("expected 1 interface alert, got %d", len(alerts))
	}
}

func TestQueryAPI_Alerts_LimitCap(t *testing.T) {
	fx := newQueryFixture(t)
	h := AlertsHandler(fx.dataDir)
	// ask for 5000 -> capped to AlertsMaxLimit (1000)
	_, body := doGet(t, h, url.Values{"limit": {"5000"}})
	if body["limit"] != float64(AlertsMaxLimit) {
		t.Fatalf("expected limit capped to %d, got %v", AlertsMaxLimit, body["limit"])
	}
}

func TestQueryAPI_Alerts_MissingFileIsEmpty(t *testing.T) {
	dir := t.TempDir()
	h := AlertsHandler(dir) // no detect_alerts.jsonl present
	code, body := doGet(t, h, nil)
	if code != http.StatusOK {
		t.Fatalf("status=%d body=%v", code, body)
	}
	alerts, _ := body["alerts"].([]any)
	if len(alerts) != 0 {
		t.Fatalf("expected empty alerts on missing file, got %d", len(alerts))
	}
}

// ---------------------------------------------------------------------------
// /api/tickets/list
// ---------------------------------------------------------------------------

func TestQueryAPI_Tickets_FilterByState(t *testing.T) {
	fx := newQueryFixture(t)
	h := TicketsHandler(fx.ticketStore)
	code, body := doGet(t, h, url.Values{"state": {"triaged"}})
	if code != http.StatusOK {
		t.Fatalf("status=%d body=%v", code, body)
	}
	tickets, _ := body["tickets"].([]any)
	// fixture: 0->triaged, 1->dispatched, 2->new, 3->new
	// triaged state has 1 ticket (index 0).
	if len(tickets) != 1 {
		t.Fatalf("expected 1 triaged ticket, got %d", len(tickets))
	}
}

func TestQueryAPI_Tickets_FilterByPriority(t *testing.T) {
	fx := newQueryFixture(t)
	h := TicketsHandler(fx.ticketStore)
	code, body := doGet(t, h, url.Values{"priority": {"P2"}})
	if code != http.StatusOK {
		t.Fatalf("status=%d body=%v", code, body)
	}
	tickets, _ := body["tickets"].([]any)
	if len(tickets) != 2 {
		t.Fatalf("expected 2 P2 tickets, got %d", len(tickets))
	}
}

func TestQueryAPI_Tickets_FilterByAssignee(t *testing.T) {
	fx := newQueryFixture(t)
	h := TicketsHandler(fx.ticketStore)
	code, body := doGet(t, h, url.Values{"assignee": {"ops"}})
	if code != http.StatusOK {
		t.Fatalf("status=%d body=%v", code, body)
	}
	tickets, _ := body["tickets"].([]any)
	// assignee: 0=ops, 1=ops, 2=wang, 3=li
	if len(tickets) != 2 {
		t.Fatalf("expected 2 ops tickets, got %d", len(tickets))
	}
}

func TestQueryAPI_Tickets_InvalidState400(t *testing.T) {
	fx := newQueryFixture(t)
	h := TicketsHandler(fx.ticketStore)
	req := httptest.NewRequest(http.MethodGet, "/api/test?state=bogus", nil)
	rr := httptest.NewRecorder()
	h(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rr.Code)
	}
}

func TestQueryAPI_Tickets_InvalidPriority400(t *testing.T) {
	fx := newQueryFixture(t)
	h := TicketsHandler(fx.ticketStore)
	req := httptest.NewRequest(http.MethodGet, "/api/test?priority=P9", nil)
	rr := httptest.NewRecorder()
	h(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rr.Code)
	}
}

// ---------------------------------------------------------------------------
// /api/incidents
// ---------------------------------------------------------------------------

func TestQueryAPI_Incidents_EmptyEngine(t *testing.T) {
	fx := newQueryFixture(t)
	h := IncidentsHandler(fx.corrEngine)
	code, body := doGet(t, h, nil)
	if code != http.StatusOK {
		t.Fatalf("status=%d body=%v", code, body)
	}
	incidents, _ := body["incidents"].([]any)
	if len(incidents) != 0 {
		t.Fatalf("expected empty incidents, got %d", len(incidents))
	}
}

func TestQueryAPI_Incidents_NilEngineSafe(t *testing.T) {
	h := IncidentsHandler(nil)
	code, body := doGet(t, h, nil)
	if code != http.StatusOK {
		t.Fatalf("status=%d body=%v", code, body)
	}
	incidents, _ := body["incidents"].([]any)
	if len(incidents) != 0 {
		t.Fatalf("expected empty incidents for nil engine, got %d", len(incidents))
	}
}

func TestQueryAPI_Incidents_LimitDefault(t *testing.T) {
	fx := newQueryFixture(t)
	h := IncidentsHandler(fx.corrEngine)
	_, body := doGet(t, h, nil)
	if body["limit"] != float64(IncidentsDefaultLimit) {
		t.Fatalf("expected default limit %d, got %v", IncidentsDefaultLimit, body["limit"])
	}
}

func TestQueryAPI_Incidents_InvalidTime400(t *testing.T) {
	fx := newQueryFixture(t)
	h := IncidentsHandler(fx.corrEngine)
	req := httptest.NewRequest(http.MethodGet, "/api/test?from=garbage", nil)
	rr := httptest.NewRecorder()
	h(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rr.Code)
	}
}

// ---------------------------------------------------------------------------
// method-not-allowed
// ---------------------------------------------------------------------------

func TestQueryAPI_MethodNotAllowed(t *testing.T) {
	fx := newQueryFixture(t)
	handlers := map[string]http.HandlerFunc{
		"/api/events":    EventsHandler(fx.store),
		"/api/alerts":    AlertsHandler(fx.dataDir),
		"/api/tickets":   TicketsHandler(fx.ticketStore),
		"/api/incidents": IncidentsHandler(fx.corrEngine),
	}
	for path, h := range handlers {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader("{}"))
		rr := httptest.NewRecorder()
		h(rr, req)
		if rr.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s: expected 405 for POST, got %d", path, rr.Code)
		}
	}
}
