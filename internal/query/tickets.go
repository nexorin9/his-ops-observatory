// Package query — tickets.go: the /api/tickets query handler (T25).
//
// This is the *list* side of the ticket pool. The full lifecycle
// (create / transition / detail) already lives in the ticket
// package's own HTTP handler (ticket.NewHTTPHandler). T25 just adds
// a filterable read-back so the dashboard's "open tickets" card
// can ask for state=triaged&assignee=ops&from=2026-10-17 in a
// single call, instead of pulling every row and filtering in JS.
//
// State values are validated against ticket.AllStates() so a typo
// in the query string returns 400 rather than silently returning
// an empty page. The ticket list endpoint must always be cheap —
// it is polled by the dashboard — so we do not join ticket_events
// here. The detail endpoint at /api/tickets/{id} (T11) covers
// the lifecycle audit trail.
package query

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"his-ops-observatory/internal/ticket"
)

const (
	TicketsDefaultLimit = 100
	TicketsMaxLimit     = 500
)

// TicketsHandler returns an http.HandlerFunc that serves
// /api/tickets as a *list* (the existing ticket.NewHTTPHandler
// still owns /api/tickets and /api/tickets/{id} for create +
// transition). The two mount points do not collide because
// Go's http.ServeMux routes /api/tickets (no trailing slash) to
// the most-specific match. To keep the surface area small we
// expose this handler under /api/tickets/list instead.
//
// In practice main.go wires TicketsHandler as a sibling route;
// the URL contract here is `/api/tickets/list`.
func TicketsHandler(st *ticket.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		q := r.URL.Query()
		state := strings.TrimSpace(q.Get("state"))
		if state != "" {
			ok := false
			for _, s := range ticket.AllStates() {
				if string(s) == state {
					ok = true
					break
				}
			}
			if !ok {
				http.Error(w, "invalid state: "+state, http.StatusBadRequest)
				return
			}
		}
		priority := strings.TrimSpace(q.Get("priority"))
		if priority != "" && priority != "P1" && priority != "P2" && priority != "P3" {
			http.Error(w, "invalid priority: "+priority, http.StatusBadRequest)
			return
		}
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
		limit := TicketsDefaultLimit
		if v := q.Get("limit"); v != "" {
			n, perr := strconv.Atoi(v)
			if perr != nil || n <= 0 {
				http.Error(w, "invalid limit", http.StatusBadRequest)
				return
			}
			if n > TicketsMaxLimit {
				n = TicketsMaxLimit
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
		assignee := strings.TrimSpace(q.Get("assignee"))
		machineID := strings.TrimSpace(q.Get("machine_id"))
		rows, err := st.QueryFiltered(r.Context(), ticket.TicketFilter{
			State:     state,
			Assignee:  assignee,
			FromMs:    fromMs,
			ToMs:      toMs,
			Priority:  priority,
			MachineID: machineID,
			Limit:     limit,
			Offset:    offset,
		})
		if err != nil {
			http.Error(w, "tickets query failed: "+err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"tickets":    rows,
			"count":      len(rows),
			"limit":      limit,
			"offset":     offset,
			"state":      state,
			"priority":   priority,
			"assignee":   assignee,
			"machine_id": machineID,
			"from_ms":    fromMs,
			"to_ms":      toMs,
		})
	}
}
