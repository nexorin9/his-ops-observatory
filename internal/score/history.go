// Package score — history.go: 7-day / 90-day rolling health-score
// history persisted to data/health_history.jsonl.
//
// The score package owns Compute() but does not own persistence.
// The HTTP handler is the only caller that turns a freshly-computed
// Health into a JSONL row, and it does so once per /api/health hit
// (idempotent on the same day: re-appending today's date is a
// no-op so the dashboard's 5s refresh does not inflate the file).
//
// On-disk format — one JSON object per line, sorted keys for
// determinism:
//
//	{"date":"2026-10-18","overall_score":82.3,"interface":90.1,"channel":71.4,"ticket":85.0}
//
// 90-day rolling retention is enforced on every AppendToday call:
// entries older than 90 days are filtered out before the rewrite.
// We keep the rewrite in-place (truncate + rewrite) rather than
// per-line delete so the file is always consistent at the end of
// the call, even if the process crashes mid-rewrite (worst case:
// the rewrite was a no-op and the old file is still on disk).
package score

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// HistoryRetention is the on-disk retention window. 90 days lines
// up with the audit-log retention so the on-call can pull the same
// date range from both stores and have consistent coverage.
const HistoryRetention = 90 * 24 * time.Hour

// historyMu serialises AppendToday + LoadHistory against the same
// JSONL file. Single-process contention only; the file is a
// /api/health hot path so the lock is held for milliseconds.
var historyMu sync.Mutex

// historyFilePath resolves the JSONL path under dataDir. The
// directory is created lazily inside AppendToday so tests can
// pass a fresh t.TempDir() without pre-creating sub-dirs.
func historyFilePath(dataDir string) string {
	if dataDir == "" {
		dataDir = "data"
	}
	return filepath.Join(dataDir, "health_history.jsonl")
}

// AppendToday writes one HistoryPoint to data/health_history.jsonl,
// keyed by the current local date. Re-appending the same date is a
// no-op (the new score replaces the old) so the dashboard's 5s
// refresh does not bloat the file. After the append, rows older
// than HistoryRetention are pruned.
func AppendToday(dataDir string, h Health) error {
	historyMu.Lock()
	defer historyMu.Unlock()
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return fmt.Errorf("history mkdir: %w", err)
	}
	today := time.Now().Format("2006-01-02")
	pt := HistoryPoint{
		Date:         today,
		OverallScore: h.OverallScore,
		Interface:    h.SubScores.Interface,
		Channel:      h.SubScores.Channel,
		Ticket:       h.SubScores.Ticket,
	}
	// Load existing points so we can (1) dedup today and (2) prune
	// old rows in the same write. Cheap at 90 rows.
	existing, err := loadHistoryNoLock(dataDir)
	if err != nil {
		return err
	}
	merged := upsertPoint(existing, pt)
	pruned := pruneOlderThan(merged, time.Now().Add(-HistoryRetention))
	return writeAll(dataDir, pruned)
}

// LoadHistory returns the most recent `days` HistoryPoints, oldest
// first. Returns an empty slice when the file does not exist yet
// (first run). The result is JSONL-safe and ready to be assigned
// to Health.History for the wire.
func LoadHistory(dataDir string, days int) ([]HistoryPoint, error) {
	historyMu.Lock()
	defer historyMu.Unlock()
	all, err := loadHistoryNoLock(dataDir)
	if err != nil {
		return nil, err
	}
	if days > 0 && len(all) > days {
		all = all[len(all)-days:]
	}
	return all, nil
}

// loadHistoryNoLock reads the file and parses it line-by-line.
// Malformed lines are skipped silently (forward-compat: a future
// version adding a field must not brick the parser on old files).
func loadHistoryNoLock(dataDir string) ([]HistoryPoint, error) {
	path := historyFilePath(dataDir)
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("history open: %w", err)
	}
	defer f.Close()
	var out []HistoryPoint
	sc := bufio.NewScanner(f)
	// Allow up to 64 KiB per line — well above the ~200 bytes we
	// emit today, future-proof for richer rows.
	sc.Buffer(make([]byte, 0, 4096), 64*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var pt HistoryPoint
		if err := json.Unmarshal([]byte(line), &pt); err != nil {
			// Skip malformed lines — see comment above.
			continue
		}
		out = append(out, pt)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("history scan: %w", err)
	}
	// Ensure deterministic ascending order so the dedup loop below
	// and the LoadHistory tail-trim are stable.
	sort.Slice(out, func(i, j int) bool { return out[i].Date < out[j].Date })
	return out, nil
}

// upsertPoint replaces the entry for the same date, or appends the
// new one. Preserves ascending date order.
func upsertPoint(existing []HistoryPoint, pt HistoryPoint) []HistoryPoint {
	for i, e := range existing {
		if e.Date == pt.Date {
			existing[i] = pt
			return existing
		}
	}
	out := append(existing, pt)
	sort.Slice(out, func(i, j int) bool { return out[i].Date < out[j].Date })
	return out
}

// pruneOlderThan removes entries dated strictly before the cutoff.
func pruneOlderThan(in []HistoryPoint, cutoff time.Time) []HistoryPoint {
	cutoffStr := cutoff.Format("2006-01-02")
	out := in[:0]
	for _, pt := range in {
		if pt.Date >= cutoffStr {
			out = append(out, pt)
		}
	}
	return out
}

// writeAll rewrites the file with one JSON line per point. The
// rewrite is atomic-ish: write to a temp file in the same dir, then
// rename. The rename is atomic on POSIX; on Windows it is
// best-effort but acceptable for a 90-day log that is rewritten at
// most once per /api/health call.
func writeAll(dataDir string, pts []HistoryPoint) error {
	path := historyFilePath(dataDir)
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("history tmp open: %w", err)
	}
	for _, pt := range pts {
		b, err := json.Marshal(pt)
		if err != nil {
			f.Close()
			os.Remove(tmp)
			return fmt.Errorf("history marshal: %w", err)
		}
		if _, err := f.Write(append(b, '\n')); err != nil {
			f.Close()
			os.Remove(tmp)
			return fmt.Errorf("history write: %w", err)
		}
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("history close: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("history rename: %w", err)
	}
	return nil
}
