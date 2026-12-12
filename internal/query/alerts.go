// Package query — alerts.go: the /api/alerts handler (T25).
//
// Reads from <dataDir>/detect_alerts.jsonl (the on-disk Detect
// stage output) and supports three filters: time range, severity
// (info | warn | crit), and axis (interface | channel | rate).
// The result is JSONL-style, newest-first, capped at the limit.
//
// The Detect engine's broadcast loop also keeps the in-memory
// `lastAlerts` slice for the recovery evaluator; the JSONL file is
// the durable read-side, and the dashboard reads from there so a
// page reload does not lose history.
package query

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"his-ops-observatory/internal/detect"
)

const (
	AlertsDefaultLimit = 100
	AlertsMaxLimit     = 1000
)

// AlertsHandler returns an http.HandlerFunc that serves /api/alerts.
// `dataDir` is the directory containing detect_alerts.jsonl (the
// store.DataDir-style path). Missing files emit an empty page
// rather than 500 — the alert pipeline may not have fired yet
// and the dashboard polls every few seconds.
func AlertsHandler(dataDir string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		q := r.URL.Query()
		from, err := parseTimeParam(q.Get("from"))
		if err != nil {
			http.Error(w, "invalid from: "+err.Error(), http.StatusBadRequest)
			return
		}
		to, err := parseTimeParam(q.Get("to"))
		if err != nil {
			http.Error(w, "invalid to: "+err.Error(), http.StatusBadRequest)
			return
		}
		limit := AlertsDefaultLimit
		if v := q.Get("limit"); v != "" {
			n, perr := strconv.Atoi(v)
			if perr != nil || n <= 0 {
				http.Error(w, "invalid limit", http.StatusBadRequest)
				return
			}
			if n > AlertsMaxLimit {
				n = AlertsMaxLimit
			}
			limit = n
		}
		severity := strings.TrimSpace(q.Get("severity"))
		axis := strings.TrimSpace(q.Get("axis"))
		rows, err := detect.LoadAlerts(dataDir, detect.AlertFilter{
			From:     from,
			To:       to,
			Severity: severity,
			Axis:     axis,
			Limit:    limit,
		})
		if err != nil {
			http.Error(w, "alerts query failed: "+err.Error(), http.StatusInternalServerError)
			return
		}
		// Normalise DetectedAt to UTC for stable JSON output.
		for i := range rows {
			rows[i].DetectedAt = rows[i].DetectedAt.UTC()
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"alerts":   rows,
			"count":    len(rows),
			"limit":    limit,
			"severity": severity,
			"axis":     axis,
			"from":     formatTimeOpt(from),
			"to":       formatTimeOpt(to),
		})
	}
}

// formatTimeOpt emits "" for the zero time so the JSON payload
// does not carry a confusing 0001-01-01T00:00:00Z marker.
func formatTimeOpt(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}
