// Package collector_mgr — HTTP handler for the per-collector
// health list. The previous T18 implementation inlined this
// handler in cmd/hisops/main.go; this file pulls it out so the
// detail endpoint (detail.go) and the dashboard fetch can share
// the same Manager wiring without main.go growing further.
package collector_mgr

import (
	"encoding/json"
	"net/http"
	"time"
)

// nowMs is a thin wrapper that returns the current unix-ms
// timestamp. Centralized so the test can monkey-patch it via
// build tags if a deterministic timestamp is ever needed.
func nowMs() int64 { return time.Now().UnixMilli() }

// HealthPath is the URL path the package expects main.go to
// register. Exported so a test that builds its own mux does not
// have to hardcode the same string twice.
const HealthPath = "/api/collectors/health"

// HealthResponse is the JSON body returned by HealthHandler. It
// is split out so the dashboard can switch on `count` and
// `generated_at_ms` without re-parsing the snapshot array.
type HealthResponse struct {
	Count         int        `json:"count"`
	GeneratedAtMs int64      `json:"generated_at_ms"`
	Collectors    []Snapshot `json:"collectors"`
}

// HealthHandler returns the current snapshot list of every
// registered collector. The JSON is small (a few hundred bytes
// for 4 collectors) so we do not bother streaming — a plain
// json.NewEncoder is enough.
//
// Authorization is enforced by the middleware chain in main.go
// (T23 Basic Auth); this handler does NOT redo the check.
func HealthHandler(mgr *Manager) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		snaps := mgr.Snapshots()
		resp := HealthResponse{
			Count:         len(snaps),
			GeneratedAtMs: nowMs(),
			Collectors:    snaps,
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		// Encode errors here are unrecoverable (broken pipe, etc.);
		// the http.Server will log them and the client gets a
		// truncated body. Not worth a retry loop on a JSON payload
		// this small.
		_ = json.NewEncoder(w).Encode(resp)
	}
}
