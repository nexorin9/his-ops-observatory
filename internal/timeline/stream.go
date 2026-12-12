package timeline

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"his-ops-observatory/internal/store"
)

// StreamHandler is the T32 SSE feed. It reuses the same store
// Recent() back-end as the main /api/stream so the timeline
// page shows the same row ordering as the dashboard — but
// with a different envelope shape so the timeline page does
// not have to filter the dashboard's `count + events` payload
// in the browser.
//
// Wire format:
//   - On connect: an initial `event: open\ndata: {...}\n\n`
//     so the browser can render the "connected" state without
//     waiting up to 2s for the first heartbeat.
//   - Every 2s: a `event: heartbeat` (no data) to keep the
//     connection open through proxies.
//   - Every 1s: a `event: tick\ndata: {"ts_ms":...}\n\n` so
//     the timeline page can advance its now-marker.
//   - Every 6s: a `event: payload\ndata: {"events":[...]}\n\n`
//     with the latest 50 events. This matches the cadence of
//     the existing /api/stream so any load testing done for
//     /api/stream is directly applicable.
//
// The handler does NOT poll every 1s. SSE's value over polling
// is that the connection stays open — we still tick on a
// fixed schedule so the JSON payloads are byte-stable across
// runs and can be snapshot-tested.
func StreamHandler(st *store.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Accel-Buffering", "no")
		w.Header().Set("Connection", "keep-alive")
		w.WriteHeader(http.StatusOK)

		// Initial newline so the client knows the stream is
		// open even if the first event is delayed by the
		// store read.
		if _, err := io.WriteString(w, ": stream-open\n\n"); err != nil {
			return
		}
		flusher.Flush()

		ctx := r.Context()
		// Tick intervals chosen so the 6s payload aligns
		// with the existing /api/stream cadence. 2s heartbeat
		// prevents proxy timeouts (nginx default 60s, but
		// hospital proxies vary).
		heartbeat := time.NewTicker(2 * time.Second)
		tick := time.NewTicker(1 * time.Second)
		payload := time.NewTicker(6 * time.Second)
		defer heartbeat.Stop()
		defer tick.Stop()
		defer payload.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-heartbeat.C:
				if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
					return
				}
				flusher.Flush()
			case <-tick.C:
				ts := time.Now().UnixMilli()
				payload, _ := json.Marshal(map[string]any{"ts_ms": ts})
				if _, err := fmt.Fprintf(w, "event: tick\ndata: %s\n\n", payload); err != nil {
					return
				}
				flusher.Flush()
			case <-payload.C:
				evs, err := recentEvents(ctx, st, 50)
				if err != nil {
					if _, werr := io.WriteString(w, "event: error\ndata: {\"err\":\"store read failed\"}\n\n"); werr != nil {
						return
					}
					flusher.Flush()
					continue
				}
				body, _ := json.Marshal(map[string]any{
					"ts_ms":  time.Now().UnixMilli(),
					"events": evs,
					"count":  len(evs),
				})
				if _, err := fmt.Fprintf(w, "event: payload\ndata: %s\n\n", body); err != nil {
					return
				}
				flusher.Flush()
			}
		}
	}
}

// recentEvents is a thin wrapper around store.Recent with a
// 3s deadline so a stuck SQLite read cannot stall the SSE loop
// past the 6s payload tick.
func recentEvents(ctx context.Context, st *store.Store, n int) ([]store.Event, error) {
	c, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	evs, err := st.Recent(c, n)
	if err != nil {
		return nil, err
	}
	if evs == nil {
		return []store.Event{}, nil
	}
	return evs, nil
}
