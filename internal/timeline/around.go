package timeline

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"

	"his-ops-observatory/internal/correlation"
	"his-ops-observatory/internal/store"
	"his-ops-observatory/internal/ticket"
)

// DefaultWindow is the symmetric ±window applied when
// ?around_event_id=X is given without ?window. 5 minutes matches
// the on-call mental model: "show me the 5 minutes before and
// after the alert", not "show me everything since boot". The
// window applies to the event timestamp, not the request time.
const DefaultWindow = 5 * time.Minute

// MaxWindow guards against a script accidentally asking for
// ?window=24h. The events table scan in 5-minute buckets keeps
// the response under 50ms; 24h would blow past the 3s ctx
// timeout on a multi-source install.
const MaxWindow = 1 * time.Hour

// AroundResponse is the JSON shape returned by /api/timeline
// ?around_event_id=X. We bundle events + incidents + tickets
// so the engineer sees the whole incident in one response —
// no second round trip to /api/incidents or /api/tickets.
type AroundResponse struct {
	EventID    int64               `json:"event_id"`
	TargetMs   int64               `json:"target_ts_ms"`
	WindowMs   int64               `json:"window_ms"`
	FromMs     int64               `json:"from_ms"`
	ToMs       int64               `json:"to_ms"`
	Events     []store.Event       `json:"events"`
	Count      int                 `json:"count"`
	Incidents  []correlation.Incident `json:"incidents"`
	Tickets    []ticket.Ticket     `json:"tickets"`
	HasIncident bool               `json:"has_incident"`
	HasTicket   bool               `json:"has_ticket"`
	GeneratedAtMs int64            `json:"generated_at_ms"`
}

// AroundHandler is the "围绕事件 X" query. Steps:
//   1. parse ?around_event_id (required) + ?window (optional)
//   2. SELECT the target row by primary key to get its ts_ms
//      (clients pass the id, not the timestamp — the id is
//      what SSE / on-screen click handlers have on hand)
//   3. window = [target.ts - window, target.ts + window]
//   4. QueryFiltered on the events table
//   5. IncidentsRange on the correlation engine (may be nil)
//   6. Ticket.QueryFiltered on updated_at_ms (may be nil)
//
// All three reads share the same window so the response is
// self-consistent: an incident that fired inside the window is
// in the same JSON envelope as the event that caused it.
func AroundHandler(st *store.Store, eng *correlation.Engine, tickets *ticket.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		q := r.URL.Query()
		idStr := strings.TrimSpace(q.Get("around_event_id"))
		if idStr == "" {
			http.Error(w, "around_event_id is required", http.StatusBadRequest)
			return
		}
		id, err := strconv.ParseInt(idStr, 10, 64)
		if err != nil || id <= 0 {
			http.Error(w, "around_event_id must be a positive integer", http.StatusBadRequest)
			return
		}
		window := DefaultWindow
		if wStr := strings.TrimSpace(q.Get("window")); wStr != "" {
			d, perr := time.ParseDuration(wStr)
			if perr != nil || d <= 0 {
				http.Error(w, "window must be a positive duration (e.g. 5m, 30s, 1h)", http.StatusBadRequest)
				return
			}
			if d > MaxWindow {
				d = MaxWindow
			}
			window = d
		}

		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()

		targetMs, err := lookupEventTs(ctx, st, id)
		if err != nil {
			http.Error(w, "event not found", http.StatusNotFound)
			return
		}

		from := targetMs - window.Milliseconds()
		to := targetMs + window.Milliseconds()

		evs, err := st.QueryFiltered(ctx, store.EventFilter{
			FromMs: from,
			ToMs:   to,
			Limit:  MaxLimit,
		})
		if err != nil {
			http.Error(w, "store read error", http.StatusInternalServerError)
			return
		}

		resp := AroundResponse{
			EventID:      id,
			TargetMs:     targetMs,
			WindowMs:     window.Milliseconds(),
			FromMs:       from,
			ToMs:         to,
			Events:       evs,
			Count:        len(evs),
			// Always emit [] for incidents / tickets so JSON
			// consumers can iterate without a nil-check, even
			// when the corresponding back-end is not wired
			// (the test fixture and the demo path both pass
			// nil for eng / tickets).
			Incidents:     []correlation.Incident{},
			Tickets:       []ticket.Ticket{},
			GeneratedAtMs: time.Now().UnixMilli(),
		}

		if eng != nil {
			incs, err := eng.IncidentsRange(ctx, from, to, 50)
			if err == nil && incs != nil {
				resp.Incidents = incs
				resp.HasIncident = len(incs) > 0
			}
		}
		if tickets != nil {
			// Tickets are time-filtered by updated_at_ms; the
			// window captures both pre-existing tickets that
			// were updated near the target event AND any
			// ticket created downstream of a correlated alert.
			// 50 is the same ceiling the existing /api/tickets
			// handler defaults to.
			ts, err := tickets.QueryFiltered(ctx, ticket.TicketFilter{
				FromMs: from,
				ToMs:   to,
				Limit:  50,
			})
			if err == nil && ts != nil {
				resp.Tickets = ts
				resp.HasTicket = len(ts) > 0
			}
		}
		writeJSON(w, http.StatusOK, resp)
	}
}

// lookupEventTs reads the events table by primary key and
// returns its ts_ms. We do this rather than taking ?ts_ms=
// because (a) the dashboard hands the engineer an event id, not
// a timestamp; (b) the ts_ms might not survive a vacuum /
// partition move; (c) the id is what SSE delivery uses.
func lookupEventTs(ctx context.Context, st *store.Store, id int64) (int64, error) {
	row := st.Conn().QueryRowContext(ctx,
		`SELECT ts_ms FROM events WHERE id = ?`, id)
	var ts int64
	if err := row.Scan(&ts); err != nil {
		return 0, err
	}
	return ts, nil
}
