// Package timeline serves the T32 replay endpoint family used by
// engineers to reconstruct "what happened around 14:32 when HIS
// went slow?". It exposes three routes:
//
//   GET /api/timeline?from=&to=&limit=         — events in a time range
//   GET /api/timeline?around_event_id=&window= — events around a known id
//   GET /api/timeline/stream                   — SSE feed of new events
//
// All three share the same JSON shape for an event row
// (store.Event) so the dashboard can render any of them through
// the same component. The windowed around-endpoint additionally
// bundles related incidents + tickets in the same response, so the
// engineer does not have to open three browser tabs to ask
// "is there an open ticket about this incident at this time".
//
// The package is intentionally read-only. State changes (ticket
// transitions, alert acknowledges) live in their own packages;
// timeline only re-uses the existing query APIs.
package timeline

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"his-ops-observatory/internal/store"
)

// PathDefault is the read-only replay endpoint mounted by main.go
// at /api/timeline (no trailing slash; query string drives the
// shape). The route is split from the SSE route so the long-poll
// path is independent of the streaming path and a 502 on the
// stream cannot block a /api/timeline range query.
const PathDefault = "/api/timeline"

// PathStream is the SSE variant. Mounted with trailing slash so
// Go 1.22+ ServeMux's longest-prefix matching keeps it under the
// /api/timeline subtree without colliding with PathDefault.
const PathStream = "/api/timeline/stream"

// PathIncidentDetail is the around-event endpoint exposed at the
// same /api/timeline prefix with ?around_event_id=X. We keep a
// separate constant so route registration in main.go stays
// auditable; the runtime discrimination between range vs around
// is inside RangeHandler / AroundHandler themselves.
const PathIncidentDetail = "/api/timeline/incident"

// DefaultRangeWindow is applied when neither ?from nor ?to is
// supplied. One hour matches the dashboard's "1h" toggle in the
// topbar; 24h would be too coarse for the on-call hot path.
const DefaultRangeWindow = 1 * time.Hour

// DefaultLimit caps the response size on the range endpoint. 200
// events is enough to fill one screen of the existing dashboard
// and matches the JS MAX_LIST constant in web/app.js. Callers
// asking for more get clamped here, not silently truncated.
const DefaultLimit = 200

// MaxLimit is the hard ceiling. Past 200 the JSON response gets
// bigger than the SSE payload and the dashboard can no longer
// re-render in <100ms. Past 1000 the wire cost becomes the
// bottleneck, not the JS render.
const MaxLimit = 1000

// RangeHandler returns /api/timeline?from=&to=&limit= events
// in descending ts order. Both bounds are inclusive, in unix
// milliseconds, matching the storage layer's ts_ms column.
// Missing bounds fall back to DefaultRangeWindow relative to
// now; this keeps the URL short for the on-call "what's hot?"
// use case while still giving scripted clients a way to ask
// for an exact window.
func RangeHandler(st *store.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		q := r.URL.Query()
		now := time.Now().UnixMilli()

		from, fromOK, err := parseTimeMs(q.Get("from"))
		if err != nil {
			http.Error(w, "from: "+err.Error(), http.StatusBadRequest)
			return
		}
		to, _, err := parseTimeMs(q.Get("to"))
		if err != nil {
			http.Error(w, "to: "+err.Error(), http.StatusBadRequest)
			return
		}
		if !fromOK && to == 0 {
			from = now - DefaultRangeWindow.Milliseconds()
			to = now
		} else if !fromOK && to > 0 {
			from = to - DefaultRangeWindow.Milliseconds()
		} else if fromOK && to == 0 {
			to = now
		}
		if from > to {
			http.Error(w, "from must be <= to", http.StatusBadRequest)
			return
		}
		limit := parseLimit(q.Get("limit"))

		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		evs, err := st.QueryFiltered(ctx, store.EventFilter{
			FromMs: from,
			ToMs:   to,
			Limit:  limit,
		})
		if err != nil {
			http.Error(w, "store read error", http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"events":      evs,
			"count":       len(evs),
			"from_ms":     from,
			"to_ms":       to,
			"limit":       limit,
			"generated_at_ms": now,
		})
	}
}

// parseTimeMs accepts a unix-ms integer string OR a RFC3339
// timestamp (the dashboard sometimes formats the latter for
// human-readable URLs). Empty input returns 0 with fromOK=false
// so the caller can apply its own default.
func parseTimeMs(raw string) (int64, bool, error) {
	raw = trimAll(raw)
	if raw == "" {
		return 0, false, nil
	}
	if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
		return n, true, nil
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t.UnixMilli(), true, nil
	}
	return 0, false, &timeParseError{raw: raw}
}

type timeParseError struct{ raw string }

func (e *timeParseError) Error() string { return "invalid time: " + e.raw }

func trimAll(s string) string {
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\t') {
		s = s[1:]
	}
	for len(s) > 0 && (s[len(s)-1] == ' ' || s[len(s)-1] == '\t') {
		s = s[:len(s)-1]
	}
	return s
}

// parseLimit clamps to [1, MaxLimit]. Zero / negative / unparseable
// falls back to DefaultLimit so the dashboard's "200 events" promise
// is honored even when ?limit is omitted or junk.
func parseLimit(raw string) int {
	if raw == "" {
		return DefaultLimit
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return DefaultLimit
	}
	if n > MaxLimit {
		return MaxLimit
	}
	return n
}

// writeJSON is the single point of content-type + status emission
// for the three handlers. Keeping it package-private prevents the
// handler bodies from drifting on cache-control or content-type
// headers.
func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
