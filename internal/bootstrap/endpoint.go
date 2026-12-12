package bootstrap

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// readyResponse is the JSON payload returned by /readyz. The shape
// is stable across versions: `ready` is the boolean a load balancer
// or a kube probe would inspect; `phases` is the human-readable
// per-stage detail; `started_at_ms` and `ready_in_ms` help an
// operator correlate the response with the main.go log line that
// was emitted at boot.
type readyResponse struct {
	Ready       bool          `json:"ready"`
	Phases      []PhaseState  `json:"phases"`
	StartedAtMs int64         `json:"started_at_ms"`
	ReadyInMs   int64         `json:"ready_in_ms"`
	GeneratedAt int64         `json:"generated_at_ms"`
}

// ReadyzHandler returns an http.Handler that serves /readyz for the
// given probe. The contract:
//
//   - 200 + {"ready": true, ...} when AllOK() is true.
//   - 503 + {"ready": false, ...} otherwise, with the same shape so
//     a dashboard can render the JSON either way.
//
// We deliberately do NOT use http.ServeMux here because main.go
// already owns one; this handler is mounted at the same path the
// caller passes via http.StripPrefix (or simply as a bare handler
// if the caller wires it directly). See main.go for the wiring.
func ReadyzHandler(p *Probe) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Only GET is meaningful. POST/PUT etc. is a misuse but we
		// return 405 rather than 500 to make the API contract
		// obvious to anyone debugging from curl.
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		p.mu.RLock()
		startedMs := p.startedAtMs
		readyMs := p.finishedAtMs
		p.mu.RUnlock()

		body := readyResponse{
			Ready:       p.AllOK(),
			Phases:      p.Snapshot(),
			StartedAtMs: startedMs,
			ReadyInMs:   readyMs - startedMs,
			GeneratedAt: time.Now().UnixMilli(),
		}
		if body.ReadyInMs < 0 {
			body.ReadyInMs = 0
		}

		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		if !body.Ready {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else if r.Method == http.MethodHead {
			// HEAD: headers only, no body. Status code follows
			// the readiness verdict.
			w.WriteHeader(http.StatusOK)
			return
		} else {
			w.WriteHeader(http.StatusOK)
		}
		// Even on 503 we emit the body so operators can see which
		// phase is failing without having to re-run with curl -v.
		_ = json.NewEncoder(w).Encode(body)
	})
}

// LivezHandler returns an http.Handler that serves /livez. The
// process is "live" iff it can answer the request — that is, the
// Go runtime is responsive. We do NOT consult the probe here on
// purpose: a half-boot service that is still warming up DB or
// collectors should still be considered alive so kubelet does not
// kill it before /readyz flips green. /readyz is the gate for
// traffic; /livez is the gate for restart.
func LivezHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodHead {
			return
		}
		// "alive\n" is a fixed string so a simple bash one-liner
		// can probe it without parsing JSON. Operators know
		// "alive" from "ready" — see the comment in LivezHandler.
		fmt.Fprintln(w, "alive")
	})
}
