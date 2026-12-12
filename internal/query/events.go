// Package query — events.go: the /api/events handler (T25).
//
// The handler fans out to store.QueryFiltered, which supports four
// orthogonal filters: time range (from/to in RFC3339 / YYYY-MM-DD),
// source (his-sql | syslog | snmp | webhook | imap), machine_id
// (T21 multi-host), and standard pagination (limit / offset).
//
// The contract follows the existing /api/audit shape so the
// dashboard can drop the same query-builder on both endpoints:
// the response is `{"events": [...], "count": N, "limit": L, "offset": O}`.
// Empty matches return `[]` rather than `null` — the store layer
// already enforces this; the handler preserves it.
package query

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"his-ops-observatory/internal/store"
)

// DefaultLimit / MaxLimit bound the /api/events page size. Default
// is 50 to match the in-memory Recent() shape that the dashboard
// already polls; MaxLimit prevents a misconfigured client from
// materialising a million rows.
const (
	EventsDefaultLimit = 50
	EventsMaxLimit     = 1000
)

// EventsHandler returns an http.HandlerFunc that serves /api/events.
// The store is the only dependency: when the SQLite file is missing
// the store layer returns an empty slice and the handler emits an
// empty page (HTTP 200 with `events: []`).
func EventsHandler(st *store.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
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
		limit := EventsDefaultLimit
		if v := q.Get("limit"); v != "" {
			n, perr := strconv.Atoi(v)
			if perr != nil || n <= 0 {
				http.Error(w, "invalid limit", http.StatusBadRequest)
				return
			}
			if n > EventsMaxLimit {
				n = EventsMaxLimit
			}
			limit = n
		}
		offset := 0
		if v := q.Get("offset"); v != "" {
			n, perr := strconv.Atoi(v)
			if perr != nil || n < 0 {
				http.Error(w, "invalid offset", http.StatusBadRequest)
				return
			}
			offset = n
		}
		source := strings.TrimSpace(q.Get("source"))
		machineID := strings.TrimSpace(q.Get("machine_id"))
		rows, err := st.QueryFiltered(r.Context(), store.EventFilter{
			FromMs:    fromMs,
			ToMs:      toMs,
			Source:    source,
			MachineID: machineID,
			Limit:     limit,
			Offset:    offset,
		})
		if err != nil {
			http.Error(w, "query failed: "+err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"events":     rows,
			"count":      len(rows),
			"limit":      limit,
			"offset":     offset,
			"from_ms":    fromMs,
			"to_ms":      toMs,
			"source":     source,
			"machine_id": machineID,
		})
	}
}
