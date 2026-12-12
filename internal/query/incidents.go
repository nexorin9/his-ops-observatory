// Package query — incidents.go: the /api/incidents handler (T25).
//
// Reads from the correlation engine's SQLite (data/incidents.db).
// The correlation engine collapses a multi-axis alert burst into
// one Incident row (5-minute cooldown per signature); the dashboard
// shows the Incident list as the "事件链" card so the operator
// can drill into a single correlated event rather than chase three
// separate pages.
//
// Two filters are exposed: from / to (inclusive against
// detected_at_ms) and limit. The signature, tag, severity,
// system / channel / biz_type are all part of the row payload so
// the dashboard can build a drill-down without a second round
// trip.
package query

import (
	"encoding/json"
	"net/http"
	"strconv"

	"his-ops-observatory/internal/correlation"
)

const (
	IncidentsDefaultLimit = 50
	IncidentsMaxLimit     = 500
)

// IncidentsHandler returns an http.HandlerFunc that serves
// /api/incidents. A nil engine emits an empty page (200) — the
// correlation engine is best-effort and may not have wired in
// test mode.
func IncidentsHandler(eng *correlation.Engine) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if eng == nil {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"incidents": []any{},
				"count":     0,
				"limit":     IncidentsDefaultLimit,
			})
			return
		}
		q := r.URL.Query()
		fromMs, err := parseTimeMs(q.Get("from"))
		if err != nil {
			http.Error(w, "invalid from: "+err.Error(), http.StatusBadRequest)
			return
		}
		toMs, err := parseTimeMs(q.Get("to"))
		if err != nil {
			http.Error(w, "invalid to: "+err.Error(), http.StatusBadRequest)
			return
		}
		limit := IncidentsDefaultLimit
		if v := q.Get("limit"); v != "" {
			n, perr := strconv.Atoi(v)
			if perr != nil || n <= 0 {
				http.Error(w, "invalid limit", http.StatusBadRequest)
				return
			}
			if n > IncidentsMaxLimit {
				n = IncidentsMaxLimit
			}
			limit = n
		}
		rows, err := eng.IncidentsRange(r.Context(), fromMs, toMs, limit)
		if err != nil {
			http.Error(w, "incidents query failed: "+err.Error(), http.StatusInternalServerError)
			return
		}
		if rows == nil {
			rows = make([]correlation.Incident, 0)
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"incidents": rows,
			"count":     len(rows),
			"limit":     limit,
			"from_ms":   fromMs,
			"to_ms":     toMs,
		})
	}
}
