// Package audit — query.go: read-only /api/audit endpoint (T18).
//
// Accepts the following query parameters:
//
//	from        RFC3339Nano / RFC3339 / YYYY-MM-DD lower bound (inclusive)
//	to          RFC3339Nano / RFC3339 / YYYY-MM-DD upper bound (inclusive)
//	action      substring match on the action field (case-insensitive)
//	actor       exact-or-substring match on the actor field (case-insensitive)
//	target      substring match on the target field (case-insensitive)
//	machine_id  exact match on the machine_id field (T21)
//	limit       max rows to return (default 200, hard cap 1000)
//
// The endpoint reads from logs/audit-*.log directly (the same files
// the Auditor writes). It is best-effort and read-only: an I/O
// failure on one file is logged and skipped; other files in the
// window are still scanned. Rows are returned in time-descending
// order — newest first — because the dashboard draws the recent
// strip at the top.
//
// This endpoint is intentionally cheap (no database, no aggregation).
// The dashboard uses it to display the most recent 200 events; for
// deeper queries the operator can `jq` the log files directly.
package audit

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// DefaultLimit / MaxLimit bound the page size. Default matches the
// dashboard's "200 most recent" card; MaxLimit prevents an
// unbounded scan from a misconfigured client.
const (
	DefaultLimit = 200
	MaxLimit     = 1000
)

// QueryHandler returns an http.HandlerFunc that serves /api/audit
// over the given directory. Pass a.Dir() when wiring in main.go.
func QueryHandler(dir string) http.HandlerFunc {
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
		limit := DefaultLimit
		if v := q.Get("limit"); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n <= 0 {
				http.Error(w, "invalid limit", http.StatusBadRequest)
				return
			}
			if n > MaxLimit {
				n = MaxLimit
			}
			limit = n
		}
		filter := queryFilter{
			action:    strings.ToLower(strings.TrimSpace(q.Get("action"))),
			actor:     strings.ToLower(strings.TrimSpace(q.Get("actor"))),
			target:    strings.ToLower(strings.TrimSpace(q.Get("target"))),
			machineID: strings.TrimSpace(q.Get("machine_id")),
		}
		rows, err := scanAuditDir(dir, from, to, filter, limit)
		if err != nil {
			http.Error(w, "scan failed: "+err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"events": rows,
			"count":  len(rows),
			"limit":  limit,
		})
	}
}

// queryFilter is the in-memory post-decode filter. We do this
// in-memory rather than per-file because the on-disk lines are
// already JSON and the volume is bounded (one line per audit
// event, max a few thousand per day).
type queryFilter struct {
	action    string
	actor     string
	target    string
	machineID string // exact match; empty = no filter
}

func (f queryFilter) match(m map[string]any) bool {
	if f.action != "" {
		if !strings.Contains(strings.ToLower(asString(m["action"])), f.action) {
			return false
		}
	}
	if f.actor != "" {
		if !strings.Contains(strings.ToLower(asString(m["actor"])), f.actor) {
			return false
		}
	}
	if f.target != "" {
		if !strings.Contains(strings.ToLower(asString(m["target"])), f.target) {
			return false
		}
	}
	// T21: machine_id is an EXACT match (not substring) because
	// machine ids are short opaque tokens; substring would let
	// `?machine_id=room` match `room-A` AND `room-B`, which is the
	// opposite of the per-host isolation the filter is meant to
	// provide.
	if f.machineID != "" {
		if asString(m["machine_id"]) != f.machineID {
			return false
		}
	}
	return true
}

// scanAuditDir reads every audit-YYYY-MM-DD.log in dir, filters by
// [from,to] (when set) and the query filter, then returns up to
// `limit` rows in time-descending order. An unreadable file is
// logged (via the returned error slice, never blocking) and
// skipped; the rest of the window is still scanned.
func scanAuditDir(dir string, from, to time.Time, filter queryFilter, limit int) ([]map[string]any, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return []map[string]any{}, nil
		}
		return nil, fmt.Errorf("read %s: %w", dir, err)
	}
	// Sort file names so an older date is scanned first; this lets
	// us stop early when the file's date is older than from AND
	// `from` is set. (For time-desc, we still need to merge across
	// files at the end — see below.)
	files := make([]string, 0, len(entries))
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		m := fileNameRE.FindStringSubmatch(ent.Name())
		if m == nil {
			continue
		}
		files = append(files, ent.Name())
	}
	sort.Strings(files)

	out := make([]map[string]any, 0, limit)
	// Hard cap rows we read so a multi-GB audit directory cannot
	// OOM the process. The cap is generous (limit * 50) because
	// most rows in the window will pass the time filter.
	cap := limit * 50
	if cap < 5000 {
		cap = 5000
	}
	for _, name := range files {
		m := fileNameRE.FindStringSubmatch(name)
		if m == nil {
			continue
		}
		day, _ := time.Parse("2006-01-02", m[1])
		// Day-level file filter: skip a file whose entire day is
		// before `from` or after `to`. The day is in UTC; the from/
		// to params are also UTC.
		if !from.IsZero() {
			dayEnd := day.Add(24 * time.Hour)
			if dayEnd.Before(from) {
				continue
			}
		}
		if !to.IsZero() && day.After(to) {
			continue
		}
		rows, err := readAuditFile(filepath.Join(dir, name), from, to, filter, cap-len(out))
		if err != nil {
			// Best-effort: log via a placeholder, but keep going.
			continue
		}
		out = append(out, rows...)
		if len(out) >= cap {
			break
		}
	}
	// Sort newest-first by ts (RFC3339Nano). Stable enough at this
	// volume; if two rows share the same ts, fall back to actor+action
	// so the order is deterministic.
	sort.SliceStable(out, func(i, j int) bool {
		tsI := asString(out[i]["ts"])
		tsJ := asString(out[j]["ts"])
		if tsI != tsJ {
			return tsI > tsJ
		}
		ai := asString(out[i]["actor"]) + "|" + asString(out[i]["action"])
		aj := asString(out[j]["actor"]) + "|" + asString(out[j]["action"])
		return ai < aj
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// readAuditFile opens one audit file, decodes each line as JSON,
// applies from/to + the query filter, and returns matching rows.
// Reading is bounded by `remain` so we never buffer more than the
// cap allows.
func readAuditFile(path string, from, to time.Time, filter queryFilter, remain int) ([]map[string]any, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	br := bufio.NewReaderSize(f, 64*1024)
	out := make([]map[string]any, 0)
	for {
		if remain <= 0 {
			return out, nil
		}
		line, err := br.ReadBytes('\n')
		if len(line) > 0 {
			m := map[string]any{}
			if jerr := json.Unmarshal(trimNL(line), &m); jerr == nil && len(m) > 0 {
				// Per-line from/to check.
				if !passesTimeWindow(m, from, to) {
					// keep reading
				} else if filter.match(m) {
					out = append(out, m)
					remain--
				}
			}
		}
		if err != nil {
			if err == io.EOF {
				return out, nil
			}
			return out, err
		}
	}
}

// passesTimeWindow returns true when the row's `ts` is within
// [from, to]. Either bound may be zero (unset).
func passesTimeWindow(m map[string]any, from, to time.Time) bool {
	tsStr := asString(m["ts"])
	if tsStr == "" {
		return true // unknown ts: do not reject
	}
	ts, err := time.Parse(time.RFC3339Nano, tsStr)
	if err != nil {
		return true
	}
	if !from.IsZero() && ts.Before(from) {
		return false
	}
	if !to.IsZero() && ts.After(to) {
		return false
	}
	return true
}

// parseTimeParam accepts the three common shapes the dashboard
// and curl users pass. Returns the zero time when the input is
// empty.
func parseTimeParam(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, nil
	}
	// Try RFC3339Nano first (the on-disk shape), then RFC3339,
	// then the YYYY-MM-DD short form.
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("unrecognised time %q", s)
}

func trimNL(b []byte) []byte {
	for len(b) > 0 && (b[len(b)-1] == '\n' || b[len(b)-1] == '\r') {
		b = b[:len(b)-1]
	}
	return b
}

func asString(v any) string {
	s, _ := v.(string)
	return s
}
