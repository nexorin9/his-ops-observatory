// Package collector_mgr — HTTP handler for the per-collector
// detail endpoint. The dashboard uses this when an operator
// clicks a row in /api/collectors/health to drill into the
// 20 most recent events + 5 most recent errors. The route is
// registered by main.go as a path-with-trailing-segment; the
// handler expects a single trailing segment equal to the
// collector's registered name.
package collector_mgr

import (
	"encoding/json"
	"net/http"
	"strings"
)

// DetailPathPrefix is the URL prefix the package expects main.go
// to register. main.go must register a handler that strips the
// prefix and passes the remainder to DetailHandler. The constant
// is split from the suffix because Go's net/http does not have
// path-parameter matching built in; the mux is the standard
// library's http.ServeMux, so main.go does its own splitting.
const DetailPathPrefix = "/api/collectors/"

// DetailResponse is the JSON body returned by DetailHandler.
// The recent_events and recent_errors arrays are always present
// (possibly empty) so the client does not have to nil-check
// before iterating.
type DetailResponse struct {
	Name         string        `json:"name"`
	GeneratedAtMs int64        `json:"generated_at_ms"`
	Snapshot     Snapshot      `json:"snapshot"`
	RecentEvents []EventRecord `json:"recent_events"`
	RecentErrors []ErrorRecord `json:"recent_errors"`
}

// DetailHandler returns the snapshot + recent activity for a
// single named collector. The name is taken from the path; the
// caller (main.go's mux) is responsible for stripping
// DetailPathPrefix before invoking this function.
//
// Behavior:
//   - Unknown collector name -> 404 with a small JSON error body.
//   - Method other than GET    -> 405 with Allow: GET.
//   - Empty name (path was just DetailPathPrefix) -> 400.
//
// Authorization is enforced by the middleware chain in main.go
// (T23 Basic Auth); this handler does NOT redo the check.
func DetailHandler(mgr *Manager) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		// r.URL.Path is the full request path. We registered
		// the handler against DetailPathPrefix, so by the time
		// this function runs the path is guaranteed to start
		// with the prefix; we just trim it. Using TrimPrefix
		// rather than index math keeps the call readable.
		name := strings.TrimPrefix(r.URL.Path, DetailPathPrefix)
		if name == "" || strings.ContainsRune(name, '/') {
			// Either an empty name (path was exactly the
			// prefix) or a nested path (the standard mux
			// should not route that here, but a defensive
			// check costs nothing).
			http.Error(w, "collector name required", http.StatusBadRequest)
			return
		}
		snap, ok := mgr.SnapshotByName(name)
		if !ok {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error": "collector not found",
				"name":  name,
			})
			return
		}
		resp := DetailResponse{
			Name:          name,
			GeneratedAtMs: nowMs(),
			Snapshot:      snap,
			RecentEvents:  mgr.RecentEvents(name, MaxRecentEvents),
			RecentErrors:  mgr.RecentErrors(name, MaxRecentErrors),
		}
		// nil slices render as `null` in JSON which trips up
		// most JS clients. Coerce to empty slices so the
		// dashboard can do `resp.recent_events.length` without
		// a try/catch.
		if resp.RecentEvents == nil {
			resp.RecentEvents = []EventRecord{}
		}
		if resp.RecentErrors == nil {
			resp.RecentErrors = []ErrorRecord{}
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(resp)
	}
}
