// Package score — history_test.go: unit tests for the JSONL
// history store. T27 keeps the on-disk format backward-compatible
// (one JSON object per line, sorted keys, idempotent same-day
// upsert) so these tests are the line of defence against format
// drift.
package score

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestHistoryUnit_AppendToday_CreatesFile verifies the lazy-dir
// behaviour: a fresh empty temp dir, AppendToday should create
// data/health_history.jsonl with one line for today.
func TestHistoryUnit_AppendToday_CreatesFile(t *testing.T) {
	dir := t.TempDir()
	h := Health{
		OverallScore: 82.5,
		SubScores: SubScores{
			Interface: 90.0,
			Channel:   71.0,
			Ticket:    86.0,
		},
	}
	if err := AppendToday(dir, h); err != nil {
		t.Fatalf("AppendToday: %v", err)
	}
	path := filepath.Join(dir, "health_history.jsonl")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !strings.Contains(string(b), `"date":"`) {
		t.Fatalf("missing date field: %s", string(b))
	}
	if !strings.Contains(string(b), `"overall_score":82.5`) {
		t.Fatalf("missing overall_score: %s", string(b))
	}
	if !strings.Contains(string(b), `"interface":90`) {
		t.Fatalf("missing interface: %s", string(b))
	}
}

// TestHistoryUnit_AppendToday_Idempotent re-appends the same day
// must replace (not duplicate) the row.
func TestHistoryUnit_AppendToday_Idempotent(t *testing.T) {
	dir := t.TempDir()
	h1 := Health{OverallScore: 50.0, SubScores: SubScores{Interface: 50, Channel: 50, Ticket: 50}}
	h2 := Health{OverallScore: 80.0, SubScores: SubScores{Interface: 80, Channel: 80, Ticket: 80}}
	if err := AppendToday(dir, h1); err != nil {
		t.Fatalf("first append: %v", err)
	}
	if err := AppendToday(dir, h2); err != nil {
		t.Fatalf("second append: %v", err)
	}
	all, err := LoadHistory(dir, 0)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(all) != 1 {
		t.Fatalf("want 1 row, got %d", len(all))
	}
	if all[0].OverallScore != 80.0 {
		t.Fatalf("want overall 80.0, got %.2f", all[0].OverallScore)
	}
}

// TestHistoryUnit_LoadHistory_EmptyFile returns an empty slice
// when the file does not yet exist (first-run case).
func TestHistoryUnit_LoadHistory_EmptyFile(t *testing.T) {
	dir := t.TempDir()
	all, err := LoadHistory(dir, 7)
	if err != nil {
		t.Fatalf("load empty: %v", err)
	}
	if len(all) != 0 {
		t.Fatalf("want 0 rows, got %d", len(all))
	}
}

// TestHistoryUnit_LoadHistory_Tail trims to the requested N most
// recent points. We back-date 5 rows by writing the JSONL directly
// (AppendToday only writes today, by design).
func TestHistoryUnit_LoadHistory_Tail(t *testing.T) {
	dir := t.TempDir()
	today := time.Now()
	pts := []HistoryPoint{}
	for i := 0; i < 5; i++ {
		pts = append(pts, HistoryPoint{
			Date:         today.AddDate(0, 0, -i).Format("2006-01-02"),
			OverallScore: 70.0 + float64(i),
			Interface:    80,
			Channel:      60,
			Ticket:       75,
		})
	}
	// Rewrite the file in canonical format.
	var buf strings.Builder
	for _, p := range pts {
		b, _ := json.Marshal(p)
		buf.Write(b)
		buf.WriteByte('\n')
	}
	if err := os.WriteFile(filepath.Join(dir, "health_history.jsonl"), []byte(buf.String()), 0o644); err != nil {
		t.Fatalf("seed: %v", err)
	}
	got, err := LoadHistory(dir, 3)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("want 3 rows, got %d", len(got))
	}
	// After ascending sort, tail 3 = -2d, -1d, today → 72, 71, 70.
	if got[0].OverallScore != 72.0 {
		t.Fatalf("tail[0] want 72.0 got %.2f", got[0].OverallScore)
	}
	if got[2].OverallScore != 70.0 {
		t.Fatalf("tail[2] want 70.0 got %.2f", got[2].OverallScore)
	}
}

// TestHistoryUnit_PruneOlderThan drops rows older than the cutoff.
// We seed 100 days of data with 1-day spacing and assert the
// retention window trims everything before 90 days ago.
func TestHistoryUnit_PruneOlderThan(t *testing.T) {
	in := []HistoryPoint{}
	now := time.Now()
	for i := 0; i < 100; i++ {
		in = append(in, HistoryPoint{
			Date:         now.AddDate(0, 0, -i).Format("2006-01-02"),
			OverallScore: 50.0,
		})
	}
	cutoff := now.Add(-HistoryRetention)
	out := pruneOlderThan(in, cutoff)
	if len(out) >= len(in) {
		t.Fatalf("prune did not reduce rows: in=%d out=%d", len(in), len(out))
	}
	// The boundary date (today - 90d, inclusive) is kept; everything
	// before it is pruned. With 100 rows dated today..-99d, that
	// means 91 rows remain (today..-90d inclusive).
	if len(out) != 91 {
		t.Fatalf("want 91 retained rows (90d inclusive), got %d", len(out))
	}
}
