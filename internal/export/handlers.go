// Package export — handlers.go: the four /api/export/* HTTP
// endpoints (T28).
//
//   GET /api/export/events?format=csv|json&from=&to=&machine_id=
//   GET /api/export/alerts?format=csv|json&from=&to=&severity=&axis=
//   GET /api/export/tickets?format=csv|json&from=&to=&state=&assignee=
//   GET /api/export/weekly?format=md|markdown&week=2026-W41
//
// All four follow the same contract:
//
//   - GET only; other methods 405 with Allow: GET.
//   - The ?format query param is REQUIRED for events/alerts/tickets
//     (csv or json). For weekly it defaults to md and accepts
//     "md"/"markdown" interchangeably.
//   - Content-Type is set per format (text/csv, application/json,
//     text/markdown). The Content-Disposition header names the file
//     so a browser "Save As" lands a recognisable filename
//     (e.g. hisops-events-2026-10-18T12-00-00Z.csv).
//   - On success, a single 'export' audit row is written by the
//     helper in audit.go. The audit row's "extra" map carries the
//     operator identity, format, row count and the from/to window
//     so the dashboard's "recent exports" strip can be answered
//     without joining logs/audit.log back to the response.
//   - ?gzip=1 enables Content-Encoding: gzip for any non-md
//     response. The MD weekly is already a few KB; we do not
//     bother compressing it.
//
// The handlers are constructed by main.go at boot time; the
// factory functions take the store, ticket store, data dir and
// weekly runner so the same package can be used from cmd/hisops
// and from tests in tests/export_test.go.
package export

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"his-ops-observatory/internal/detect"
	"his-ops-observatory/internal/store"
	"his-ops-observatory/internal/ticket"
	"his-ops-observatory/internal/weekly"
)

// Defaults and ceilings shared by all four handlers. The numbers
// match the query package's ceiling so an operator cannot "ask
// for everything" through /api/export without the same cap that
// already applies to /api/events.
const (
	EventsDefaultLimit = 1000
	EventsMaxLimit     = 5000
	AlertsDefaultLimit = 200
	AlertsMaxLimit     = 2000
	TicketsDefaultLimit = 200
	TicketsMaxLimit     = 2000
)

// actorFromRequest extracts an operator identifier from a request.
// In production the auth middleware sets X-User; we honour that
// for audit and fall back to "anonymous" otherwise. The empty
// string is mapped to "anonymous" too so the audit row never
// carries an empty actor (the audit package validates that).
func actorFromRequest(r *http.Request) (actor, userName string) {
	actor = strings.TrimSpace(r.Header.Get("X-Actor"))
	if actor == "" {
		actor = strings.TrimSpace(r.Header.Get("X-User"))
	}
	if actor == "" {
		actor = "anonymous"
	}
	userName = strings.TrimSpace(r.Header.Get("X-User-Name"))
	return actor, userName
}

// parseExportParams reads the common query string fields used by
// the four handlers. Returns the params and a 400-message; the
// caller is expected to write the 400 if errMsg != "".
func parseExportParams(r *http.Request) (ExportParams, string) {
	q := r.URL.Query()
	p := ExportParams{
		Format:   strings.ToLower(strings.TrimSpace(q.Get("format"))),
		From:     strings.TrimSpace(q.Get("from")),
		To:       strings.TrimSpace(q.Get("to")),
		State:    strings.TrimSpace(q.Get("state")),
		Severity: strings.TrimSpace(q.Get("severity")),
		Axis:     strings.TrimSpace(q.Get("axis")),
		Week:     strings.TrimSpace(q.Get("week")),
	}
	if v := q.Get("gzip"); v != "" {
		p.Gzip = v == "1" || strings.EqualFold(v, "true")
	}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return p, "invalid limit: " + v
		}
		p.Limit = n
	}
	return p, ""
}

// setContentDisposition writes a download-friendly Content-
// Disposition header. Filename uses UTC timestamp to keep the
// "save as" name sortable in the OS download folder. The
// optional .gz suffix is appended when the response body is
// gzip-compressed so the saved file is what the user expects.
func setContentDisposition(w http.ResponseWriter, kind string, ext string, gzip bool) {
	suffix := ""
	if gzip {
		suffix = ".gz"
	}
	stamp := time.Now().UTC().Format("2006-01-02T15-04-05Z")
	filename := fmt.Sprintf("hisops-%s-%s.%s%s", kind, stamp, ext, suffix)
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, filename))
}

// EventsExportHandler returns the HTTP handler for
// /api/export/events.
func EventsExportHandler(st *store.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		actor, userName := actorFromRequest(r)
		p, errMsg := parseExportParams(r)
		if errMsg != "" {
			LogDenied(actor, userName, "events", p.Format, errMsg)
			http.Error(w, errMsg, http.StatusBadRequest)
			return
		}
		if p.Format != "csv" && p.Format != "json" {
			LogDenied(actor, userName, "events", p.Format, "format must be csv or json")
			http.Error(w, "format must be csv or json", http.StatusBadRequest)
			return
		}
		fromMs, err := parseFromToMs(p.From, p.To)
		if err != nil {
			LogDenied(actor, userName, "events", p.Format, err.Error())
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		limit := p.Limit
		if limit == 0 || limit > EventsMaxLimit {
			limit = EventsDefaultLimit
			if p.Limit > EventsMaxLimit {
				limit = EventsMaxLimit
			}
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		rows, err := st.QueryFiltered(ctx, store.EventFilter{
			FromMs:    fromMs[0],
			ToMs:      fromMs[1],
			Source:    strings.TrimSpace(r.URL.Query().Get("source")),
			MachineID: strings.TrimSpace(r.URL.Query().Get("machine_id")),
			Limit:     limit,
		})
		if err != nil {
			LogError(actor, userName, "events", p.Format, err.Error(), p)
			http.Error(w, "events query: "+err.Error(), http.StatusInternalServerError)
			return
		}
		evs := FromEvents(rows)
		writeRows(w, "events", p, func(w io.Writer) error {
			return WriteEventsCSV(w, evs)
		}, func(w io.Writer) error {
			return WriteEventsJSON(w, evs, p.Gzip)
		})
		LogOK(actor, userName, "events", p.Format, len(evs), p)
	}
}

// AlertsExportHandler returns the HTTP handler for
// /api/export/alerts.
func AlertsExportHandler(dataDir string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		actor, userName := actorFromRequest(r)
		p, errMsg := parseExportParams(r)
		if errMsg != "" {
			LogDenied(actor, userName, "alerts", p.Format, errMsg)
			http.Error(w, errMsg, http.StatusBadRequest)
			return
		}
		if p.Format != "csv" && p.Format != "json" {
			LogDenied(actor, userName, "alerts", p.Format, "format must be csv or json")
			http.Error(w, "format must be csv or json", http.StatusBadRequest)
			return
		}
		fromT, toT, err := parseFromToTime(p.From, p.To)
		if err != nil {
			LogDenied(actor, userName, "alerts", p.Format, err.Error())
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		limit := p.Limit
		if limit == 0 || limit > AlertsMaxLimit {
			limit = AlertsDefaultLimit
			if p.Limit > AlertsMaxLimit {
				limit = AlertsMaxLimit
			}
		}
		rows, err := detect.LoadAlerts(dataDir, detect.AlertFilter{
			From:     fromT,
			To:       toT,
			Severity: p.Severity,
			Axis:     p.Axis,
			Limit:    limit,
		})
		if err != nil {
			LogError(actor, userName, "alerts", p.Format, err.Error(), p)
			http.Error(w, "alerts query: "+err.Error(), http.StatusInternalServerError)
			return
		}
		for i := range rows {
			rows[i].DetectedAt = rows[i].DetectedAt.UTC()
		}
		alerts := FromAlerts(rows)
		writeRows(w, "alerts", p, func(w io.Writer) error {
			return WriteAlertsCSV(w, alerts)
		}, func(w io.Writer) error {
			return WriteAlertsJSON(w, alerts, p.Gzip)
		})
		LogOK(actor, userName, "alerts", p.Format, len(alerts), p)
	}
}

// TicketsExportHandler returns the HTTP handler for
// /api/export/tickets.
func TicketsExportHandler(ticketStore *ticket.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		actor, userName := actorFromRequest(r)
		p, errMsg := parseExportParams(r)
		if errMsg != "" {
			LogDenied(actor, userName, "tickets", p.Format, errMsg)
			http.Error(w, errMsg, http.StatusBadRequest)
			return
		}
		if p.Format != "csv" && p.Format != "json" {
			LogDenied(actor, userName, "tickets", p.Format, "format must be csv or json")
			http.Error(w, "format must be csv or json", http.StatusBadRequest)
			return
		}
		// Validate the optional state filter against the ticket
		// package's authoritative list so a typo returns 400
		// rather than silently an empty page.
		if p.State != "" {
			ok := false
			for _, s := range ticket.AllStates() {
				if string(s) == p.State {
					ok = true
					break
				}
			}
			if !ok {
				LogDenied(actor, userName, "tickets", p.Format, "invalid state: "+p.State)
				http.Error(w, "invalid state: "+p.State, http.StatusBadRequest)
				return
			}
		}
		fromMs, err := parseFromToMs(p.From, p.To)
		if err != nil {
			LogDenied(actor, userName, "tickets", p.Format, err.Error())
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		limit := p.Limit
		if limit == 0 || limit > TicketsMaxLimit {
			limit = TicketsDefaultLimit
			if p.Limit > TicketsMaxLimit {
				limit = TicketsMaxLimit
			}
		}
		rows, err := ticketStore.QueryFiltered(r.Context(), ticket.TicketFilter{
			State:     p.State,
			Assignee:  strings.TrimSpace(r.URL.Query().Get("assignee")),
			FromMs:    fromMs[0],
			ToMs:      fromMs[1],
			Priority:  strings.TrimSpace(r.URL.Query().Get("priority")),
			MachineID: strings.TrimSpace(r.URL.Query().Get("machine_id")),
			Limit:     limit,
		})
		if err != nil {
			LogError(actor, userName, "tickets", p.Format, err.Error(), p)
			http.Error(w, "tickets query: "+err.Error(), http.StatusInternalServerError)
			return
		}
		tks := FromTickets(rows)
		writeRows(w, "tickets", p, func(w io.Writer) error {
			return WriteTicketsCSV(w, tks)
		}, func(w io.Writer) error {
			return WriteTicketsJSON(w, tks, p.Gzip)
		})
		LogOK(actor, userName, "tickets", p.Format, len(tks), p)
	}
}

// WeeklyExportHandler returns the HTTP handler for
// /api/export/weekly. The format is fixed to markdown (the
// weekly output is always markdown); ?format=json would return
// the raw bytes wrapped in {"format":"md","count":N,"rows":...}
// but the canonical answer is the .md file, so we do not honour
// csv. The ?week=2026-W41 query selects a non-current week
// (the current week is generated on demand by the cron or by
// /api/weekly-draft).
func WeeklyExportHandler(runner *weekly.Runner) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		actor, userName := actorFromRequest(r)
		p, errMsg := parseExportParams(r)
		if errMsg != "" {
			LogDenied(actor, userName, "weekly", p.Format, errMsg)
			http.Error(w, errMsg, http.StatusBadRequest)
			return
		}
		// Default to md; accept "md", "markdown", empty.
		format := p.Format
		if format == "" {
			format = "md"
		}
		if format != "md" && format != "markdown" {
			LogDenied(actor, userName, "weekly", p.Format, "format must be md or markdown")
			http.Error(w, "weekly export format must be md or markdown", http.StatusBadRequest)
			return
		}
		var path string
		var err error
		if p.Week == "" {
			// No ?week: generate the current week's file on
			// demand so the operator does not have to wait for
			// Monday 09:00 to grab a copy.
			path, err = runner.GenerateAt(r.Context(), time.Now().UnixMilli())
		} else {
			path = weekly.WeeklyPath(runner.DataDir, p.Week)
			if _, statErr := os.Stat(path); statErr != nil {
				LogDenied(actor, userName, "weekly", p.Format, "no weekly file for "+p.Week)
				http.Error(w, "no weekly file for week: "+p.Week, http.StatusNotFound)
				return
			}
		}
		if err != nil {
			LogError(actor, userName, "weekly", p.Format, err.Error(), p)
			http.Error(w, "weekly generation: "+err.Error(), http.StatusInternalServerError)
			return
		}
		body, err := os.ReadFile(path)
		if err != nil {
			LogError(actor, userName, "weekly", p.Format, err.Error(), p)
			http.Error(w, "read weekly file: "+err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		setContentDisposition(w, "weekly", "md", false)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
		LogOK(actor, userName, "weekly", "md", 1, p)
	}
}

// parseFromToMs accepts the two strings already trimmed by
// parseExportParams and returns the (fromMs, toMs) pair. The
// returned slice index 0 is from, 1 is to. Either may be 0 to
// mean "no bound". This is a local copy of the logic in
// query/parseTimeMs so the export package can stand alone
// without exporting an internal helper from the query package.
func parseFromToMs(from, to string) ([2]int64, error) {
	out := [2]int64{0, 0}
	if from != "" {
		v, err := parseInlineTimeMs(from)
		if err != nil {
			return out, fmt.Errorf("invalid from: %w", err)
		}
		out[0] = v
	}
	if to != "" {
		v, err := parseInlineTimeMs(to)
		if err != nil {
			return out, fmt.Errorf("invalid to: %w", err)
		}
		out[1] = v
	}
	return out, nil
}

// parseFromToTime is the time.Time counterpart of
// parseFromToMs, used by the alert handler. Empty strings return
// the zero time; an unparseable string returns an error.
func parseFromToTime(from, to string) (time.Time, time.Time, error) {
	var fromT, toT time.Time
	if from != "" {
		t, err := parseInlineTime(from)
		if err != nil {
			return fromT, toT, fmt.Errorf("invalid from: %w", err)
		}
		fromT = t
	}
	if to != "" {
		t, err := parseInlineTime(to)
		if err != nil {
			return fromT, toT, fmt.Errorf("invalid to: %w", err)
		}
		toT = t
	}
	return fromT, toT, nil
}

// parseInlineTime accepts RFC3339, YYYY-MM-DD, YYYY-MM-DD HH:MM
// or YYYY-MM-DD HH:MM:SS. We duplicate the query package's
// table here so the export package is not coupled to query's
// internal symbols.
func parseInlineTime(s string) (time.Time, error) {
	for _, layout := range []string{
		time.RFC3339Nano, time.RFC3339,
		"2006-01-02 15:04:05", "2006-01-02 15:04", "2006-01-02",
	} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("unsupported time format: %s", s)
}

// parseInlineTimeMs is parseInlineTime + UnixMilli.
func parseInlineTimeMs(s string) (int64, error) {
	t, err := parseInlineTime(s)
	if err == nil {
		return t.UnixMilli(), nil
	}
	// Tolerate bare millisecond integers in the same range
	// window the query package accepts.
	if n, perr := strconv.ParseInt(s, 10, 64); perr == nil {
		if n > 1262304000000 && n < 4102444800000 {
			return n, nil
		}
	}
	return 0, fmt.Errorf("unsupported time format: %s", s)
}

// writeRows is the common tail for the three row handlers. It
// sets Content-Type, Content-Disposition, optional gzip, and
// dispatches to the right writer. The csvFn / jsonFn closures
// capture the typed slice; using a generic `interface{}` keeps
// the helper from importing encoding/csv / encoding/json itself.
func writeRows(
	w http.ResponseWriter,
	kind string,
	p ExportParams,
	csvFn func(io.Writer) error,
	jsonFn func(io.Writer) error,
) {
	if p.Format == "csv" {
		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		setContentDisposition(w, kind, "csv", false)
		w.WriteHeader(http.StatusOK)
		_ = csvFn(w)
		return
	}
	// json
	if p.Gzip {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Encoding", "gzip")
	} else {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
	}
	w.Header().Set("Cache-Control", "no-store")
	setContentDisposition(w, kind, "json", p.Gzip)
	w.WriteHeader(http.StatusOK)
	_ = jsonFn(w)
}
