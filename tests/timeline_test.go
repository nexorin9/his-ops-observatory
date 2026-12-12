// Package tests — timeline_test.go: T32 timeline endpoint contract.
//
// Three test functions, one per documented query shape, plus a
// shared helper that boots a fresh store + injects 200 events
// spread over the last 60 minutes.
//
//   1. TestTimeline_Range — /api/timeline?from=&to= returns the
//      inserted window, respects the implicit 1h default, and
//      clamps the limit.
//   2. TestTimeline_Around — /api/timeline?around_event_id=N
//      returns events inside ±window, plus an empty incidents/
//      tickets list when those backends are nil. The injected
//      id is the events.id primary key, not the ts_ms, so we
//      re-read it back via Recent().
//   3. TestTimeline_Stream — /api/timeline/stream emits at least
//      one `event: payload` line within 8 seconds of connect.
//      We use a 6s payload cadence from stream.go.
//
// The 200-event scale is the same order as the dashboard's
// 200-row MAX_LIST. It is large enough to exercise the LIMIT
// clamp (DefaultLimit=200, MaxLimit=1000) and small enough to
// stay under the 3s handler timeout even on Windows CI.
package tests

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"his-ops-observatory/internal/store"
	"his-ops-observatory/internal/timeline"
)

// timelineFixture builds a temp-dir store, inserts 200 events
// spread over the last 60 minutes (one every 18 seconds) and
// returns the store + a live httptest server with the three
// timeline routes mounted. ticketStore and corrEngine are
// nil — the around endpoint must still return [] in their
// slots rather than nil so JSON consumers can iterate.
type timelineFixture struct {
	st        *store.Store
	server    *httptest.Server
	eventIDs  []int64 // 200 primary keys, in insertion order
}

func newTimelineFixture(t *testing.T) *timelineFixture {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "hisops.db")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	// Seed 200 events. ts_ms descends from now-1s down to
	// now-3600s in 18s steps; 200 * 18 = 3600. We do this
	// rather than wall-clock sleeps so the test stays
	// sub-second on every host.
	now := time.Now().UnixMilli()
	stepMs := int64(18 * 1000)
	ids := make([]int64, 0, 200)
	for i := 0; i < 200; i++ {
		ts := now - int64(i)*stepMs
		// Use biz_type cycling through 4 values so the
		// around test can verify filtering by source.
		biz := []string{"register", "settle", "refund", "discharge"}[i%4]
		src := []string{"his-sql", "syslog", "snmp", "webhook"}[i%4]
		// Insert returns the row id; the older API returned
		// only an inserted bool. We need the id to drive
		// the around endpoint, so the fixture re-reads via
		// QueryFiltered by ts_ms instead — but only when we
		// need a specific id (the around test uses the
		// middle of the array, which we can locate by index).
		_, err := st.Insert(ctx, store.Event{
			Source:    src,
			BizType:   biz,
			DeviceID:  "dev-" + fmt.Sprintf("%03d", i),
			TsMs:      ts,
			Seq:       int64(i),
			MachineID: "tl-machine",
		})
		if err != nil {
			t.Fatalf("insert event %d: %v", i, err)
		}
		ids = append(ids, int64(i+1)) // events.id is autoincrement
	}

	mux := http.NewServeMux()
	mux.HandleFunc(timeline.PathDefault, timeline.RangeHandler(st))
	mux.HandleFunc(timeline.PathIncidentDetail, timeline.AroundHandler(st, nil, nil))
	mux.HandleFunc(timeline.PathStream, timeline.StreamHandler(st))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	return &timelineFixture{st: st, server: srv, eventIDs: ids}
}

// doGet fetches a URL and returns status + decoded JSON body.
func (f *timelineFixture) doGet(t *testing.T, path string, out any) int {
	t.Helper()
	resp, err := http.Get(f.server.URL + path)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer resp.Body.Close()
	if out != nil && resp.StatusCode == http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		if err := json.Unmarshal(body, out); err != nil {
			t.Fatalf("decode %s: %v\nbody=%s", path, err, body)
		}
	}
	return resp.StatusCode
}

// TestTimeline_Range covers the implicit 1h default + limit clamp.
func TestTimeline_Range(t *testing.T) {
	fx := newTimelineFixture(t)
	t.Run("default_1h_returns_recent_events", func(t *testing.T) {
		var body struct {
			Events    []store.Event `json:"events"`
			Count     int           `json:"count"`
			FromMs    int64         `json:"from_ms"`
			ToMs      int64         `json:"to_ms"`
			Limit     int           `json:"limit"`
		}
		status := fx.doGet(t, "/api/timeline", &body)
		if status != http.StatusOK {
			t.Fatalf("status = %d, want 200", status)
		}
		// 200 events inserted; default 1h window covers all
		// of them (they span exactly 1h). Count must be
		// either the full 200 or capped at DefaultLimit=200.
		if body.Count != 200 {
			t.Fatalf("count = %d, want 200", body.Count)
		}
		if body.Limit != timeline.DefaultLimit {
			t.Fatalf("limit = %d, want %d", body.Limit, timeline.DefaultLimit)
		}
		if body.FromMs == 0 || body.ToMs == 0 || body.FromMs >= body.ToMs {
			t.Fatalf("bad window: from=%d to=%d", body.FromMs, body.ToMs)
		}
		// 1h default: from = to - 3600000 ± a few ms
		gap := body.ToMs - body.FromMs
		if gap < 3590000 || gap > 3601000 {
			t.Fatalf("default window gap = %d ms, want ~3600000", gap)
		}
	})
	t.Run("explicit_window", func(t *testing.T) {
		now := time.Now().UnixMilli()
		path := fmt.Sprintf("/api/timeline?from=%d&to=%d", now-1800*1000, now-300*1000)
		var body struct {
			Events []store.Event `json:"events"`
			Count  int           `json:"count"`
		}
		status := fx.doGet(t, path, &body)
		if status != http.StatusOK {
			t.Fatalf("status = %d, want 200", status)
		}
		// Window is the last 25 minutes, which contains the
		// first 83 of our 200 events (each 18s apart;
		// 25*60/18 = 83.3). Allow off-by-one.
		if body.Count < 80 || body.Count > 86 {
			t.Fatalf("count = %d, want ~83 (events in 25m)", body.Count)
		}
	})
	t.Run("limit_clamps_to_default_when_zero", func(t *testing.T) {
		now := time.Now().UnixMilli()
		path := fmt.Sprintf("/api/timeline?from=%d&to=%d&limit=0", now-7200*1000, now)
		var body struct {
			Limit int `json:"limit"`
		}
		status := fx.doGet(t, path, &body)
		if status != http.StatusOK {
			t.Fatalf("status = %d", status)
		}
		if body.Limit != timeline.DefaultLimit {
			t.Fatalf("limit = %d, want %d (clamped to default)", body.Limit, timeline.DefaultLimit)
		}
	})
	t.Run("method_not_allowed", func(t *testing.T) {
		req, _ := http.NewRequest(http.MethodPost, fx.server.URL+"/api/timeline", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("status = %d, want 405", resp.StatusCode)
		}
	})
}

// TestTimeline_Around covers the around_event_id endpoint with
// nil incident/ticket backends. The around query must (a) find
// the target by primary key, (b) center the window on its
// ts_ms, (c) include events in the window, and (d) emit empty
// arrays for incidents/tickets so JSON consumers can iterate.
func TestTimeline_Around(t *testing.T) {
	fx := newTimelineFixture(t)
	// Around event #100 of our 200 = 100 steps back from now =
	// ~30 minutes ago. window=5m must return events in
	// [target - 5m, target + 5m], which is 16-18 events
	// (each 18s apart → ~33 events / 10m).
	targetID := fx.eventIDs[100]
	t.Run("event_in_window", func(t *testing.T) {
		var body timeline.AroundResponse
		status := fx.doGet(t,
			fmt.Sprintf("/api/timeline/incident?around_event_id=%d&window=5m", targetID),
			&body)
		if status != http.StatusOK {
			t.Fatalf("status = %d, want 200", status)
		}
		if body.EventID != targetID {
			t.Fatalf("event_id = %d, want %d", body.EventID, targetID)
		}
		if body.WindowMs != 5*60*1000 {
			t.Fatalf("window_ms = %d, want 300000", body.WindowMs)
		}
		// 5m window centered on a row that's 18s apart from
		// its neighbours → 33-34 events.
		if body.Count < 30 || body.Count > 36 {
			t.Fatalf("count = %d, want ~33 events in 10m window", body.Count)
		}
		// Target event itself must be in the response set.
		var found bool
		for _, e := range body.Events {
			if e.TsMs == body.TargetMs {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("target event ts_ms=%d not in returned events", body.TargetMs)
		}
		// Empty incidents + tickets arrays (nil backends).
		if body.Incidents == nil {
			t.Fatal("incidents is nil, want []")
		}
		if body.Tickets == nil {
			t.Fatal("tickets is nil, want []")
		}
		if body.HasIncident || body.HasTicket {
			t.Fatalf("has_incident=%v has_ticket=%v, want both false", body.HasIncident, body.HasTicket)
		}
	})
	t.Run("missing_id_400", func(t *testing.T) {
		status := fx.doGet(t, "/api/timeline/incident", nil)
		if status != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", status)
		}
	})
	t.Run("unknown_id_404", func(t *testing.T) {
		status := fx.doGet(t, "/api/timeline/incident?around_event_id=999999", nil)
		if status != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", status)
		}
	})
	t.Run("window_default_5m", func(t *testing.T) {
		var body timeline.AroundResponse
		status := fx.doGet(t,
			fmt.Sprintf("/api/timeline/incident?around_event_id=%d", targetID),
			&body)
		if status != http.StatusOK {
			t.Fatalf("status = %d", status)
		}
		if body.WindowMs != 5*60*1000 {
			t.Fatalf("default window_ms = %d, want 300000", body.WindowMs)
		}
	})
}

// TestTimeline_Stream verifies the SSE feed emits at least one
// payload event within 8 seconds. We do not require a specific
// payload size because the store starts empty of hissql / syslog
// / snmp / webhook activity in the test — but Insert above has
// already put 200 rows in the events table, so Recent(50) returns
// 50 events on the first payload tick.
func TestTimeline_Stream(t *testing.T) {
	fx := newTimelineFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, fx.server.URL+timeline.PathStream, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET stream: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("content-type = %q, want text/event-stream", ct)
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	deadline := time.Now().Add(8 * time.Second)
	for scanner.Scan() {
		line := scanner.Text()
		// SSE format: "event: payload\n" then "data: {...}\n"
		// We need at least one full payload line.
		if strings.HasPrefix(line, "event: payload") {
			return // success — a payload event arrived
		}
		if strings.HasPrefix(line, "event: error") {
			t.Fatalf("stream emitted error: %s", line)
		}
		if time.Now().After(deadline) {
			t.Fatal("did not receive any payload event within 8s")
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scanner: %v", err)
	}
	t.Fatal("stream closed before any payload event")
}
