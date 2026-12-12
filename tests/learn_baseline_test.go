// Package tests — learn_baseline_test.go: end-to-end contract for
// the Learn stage. Trains a baseline from 14d of synthetic SQLite
// events and asserts the JSON file is written with the fields the
// Detect stage needs. Covers the cold-start fallback path (<7d
// data) and the median+MAD math against a known distribution.
//
// Run with:
//   cd his-ops-observatory
//   go test ./tests/... -run TestLearn -v
package tests

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"his-ops-observatory/internal/learn"
	"his-ops-observatory/internal/store"
)

// anchorMs is a fixed wall-clock anchor used by every test in this
// file so window math is deterministic. It must be in the recent
// past relative to time.Now() so the SQLite DSN pragmas (WAL,
// busy_timeout) and the write timestamps look natural in the
// per-test database, but it must be far enough back to allow
// negative window offsets (e.g. 14d ago) without overflowing.
//
// 2026-10-01 00:00:00 UTC = 1788153600000 ms.
const anchorMs int64 = 1_788_153_600_000

// makeStore opens a fresh in-memory-ish store in t.TempDir(),
// seeds it with a slice of synthetic events, and returns the
// store. The caller is responsible for st.Close() (handled by
// t.Cleanup).
//
// The events are inserted via InsertBatch in one transaction so a
// 14-day load (4 sources x 1 sample/30s) finishes in <1s.
func makeStore(t *testing.T, events []store.Event) *store.Store {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "hisops.db")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	if len(events) == 0 {
		return st
	}
	if _, err := st.InsertBatch(ctx, events); err != nil {
		t.Fatalf("seed: %v", err)
	}
	return st
}

// syntheticEvents generates 14d of events for a single biz_type
// at a fixed rate (eventsPerHour). Source alternates between
// his-sql and syslog so the composite UNIQUE key covers more than
// one source.
//
// CRITICAL: the composite UNIQUE key is (source, device_id, ts_ms,
// seq). The seq counter is therefore PER (source, device_id) and
// must monotonically increase across the whole window — a global
// counter would let two rows with different sources/devices share
// the same seq at the same ts_ms, which is fine, but the test
// also relies on rows being unique. Re-starting seq per source
// keeps each (source, device_id) tuple unique across the whole
// 14d window.
func syntheticEvents(bizType string, startMs, endMs int64, eventsPerHour int) []store.Event {
	// 3_600_000 ms = 1 hour. Divide by eventsPerHour to get the
	// interval in ms. eventsPerHour=60 → 1 event per minute.
	intervalMs := int64(3_600_000 / eventsPerHour)
	if intervalMs <= 0 {
		intervalMs = 1
	}
	// seq is a per-source monotonic counter. We keep two
	// counters, one per source, so that rows with the same ts_ms
	// but different source do not collide on the (ts_ms, seq)
	// portion of the UNIQUE key.
	seq := map[string]int64{
		"his-sql": 0,
		"syslog":  0,
	}
	out := []store.Event{}
	baseCount := int64(eventsPerHour / 60)
	if baseCount < 1 {
		baseCount = 1
	}
	for ts := startMs; ts < endMs; ts += intervalMs {
		source := "his-sql"
		if (ts/intervalMs)%2 == 0 {
			source = "syslog"
		}
		s := seq[source]
		seq[source] = s + 1
		// Inject a small bounded jitter into the count so the
		// buckets are not all identical (a flat distribution
		// yields MAD=0 and would not exercise the math the
		// Detect stage depends on). The jitter cycles through
		// a prime-length pattern mixed with a hash of the
		// timestamp so that 5-min bucket sums vary across the
		// window without becoming flat.
		j := int64(ts/intervalMs) % 7
		// Mix in the source index to avoid identical sums on
		// alternating rows that share a 5-min bucket.
		if source == "syslog" {
			j = (j + 2) % 7
		}
		out = append(out, store.Event{
			Source:    source,
			BizType:   bizType,
			Count:     baseCount + j,
			DeviceID:  "view-" + bizType,
			TsMs:      ts,
			Seq:       s,
			MachineID: "test-machine",
			Raw:       `{"count":1}`,
		})
	}
	return out
}

// TestLearn_TrainFrom14dWritesBaseline is the happy-path assertion:
// given 14 days of synthetic register events, Train must produce a
// non-fallback baseline JSON with median and mad populated. The
// file is the contract surface for the Detect stage, so we read
// it back and check both shape (field names) and content (positive
// non-zero values).
func TestLearn_TrainFrom14dWritesBaseline(t *testing.T) {
	start := anchorMs - int64(14*24)*3600*1000
	end := anchorMs
	events := syntheticEvents("register", start, end, 60) // 1 per minute → 60/hr
	st := makeStore(t, events)

	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	results, err := learn.Train(ctx, st, []string{"register"}, learn.TrainConfig{
		DataDir:        dir,
		SteadyWindow:   7 * 24 * time.Hour,
		FallbackWindow: 1 * time.Hour,
		BucketSec:      300,
		Now:            time.UnixMilli(anchorMs),
	})
	if err != nil {
		t.Fatalf("train: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("expected 1 result, got %d", len(results))
	}
	r := results[0]
	if r.Skipped {
		t.Fatalf("expected register to be trained, got skipped: %s", r.SkipReason)
	}
	if r.Fallback {
		t.Fatalf("expected non-fallback baseline with 14d data, got fallback=true")
	}
	if r.SampleN < 100 {
		t.Fatalf("expected >= 100 samples (14d * 12 buckets/h * 24h = 4032), got %d", r.SampleN)
	}
	if r.Median <= 0 {
		t.Fatalf("expected median > 0, got %f", r.Median)
	}
	if r.MAD <= 0 {
		t.Fatalf("expected mad > 0 (jittered events), got %f", r.MAD)
	}

	// Read the JSON file back — Detect reads the same path.
	path := filepath.Join(dir, "baseline_register.json")
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("baseline file not written: %v", err)
	}
	payload, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read baseline: %v", err)
	}
	var bl learn.Baseline
	if err := json.Unmarshal(payload, &bl); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if bl.BizType != "register" {
		t.Fatalf("biz_type: got %q, want %q", bl.BizType, "register")
	}
	if bl.Median <= 0 {
		t.Fatalf("json median: got %f, want > 0", bl.Median)
	}
	if bl.MAD <= 0 {
		t.Fatalf("json mad: got %f, want > 0", bl.MAD)
	}
	if bl.StdDev <= 0 {
		t.Fatalf("json stddev: got %f, want > 0", bl.StdDev)
	}
	if bl.BucketSec != 300 {
		t.Fatalf("json bucket_sec: got %d, want 300", bl.BucketSec)
	}
	if bl.Fallback {
		t.Fatalf("json fallback: got true, want false")
	}
}

// TestLearn_FallbackWhenLessThan7d asserts the cold-start path:
// only 2 hours of data is available, the trainer should switch to
// the fallback window and mark the baseline as fallback=true.
// Detect will widen its z-score threshold when it reads this flag.
func TestLearn_FallbackWhenLessThan7d(t *testing.T) {
	start := anchorMs - int64(2*3600)*1000 // 2h ago
	end := anchorMs
	events := syntheticEvents("pay", start, end, 30)
	st := makeStore(t, events)

	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	results, err := learn.Train(ctx, st, []string{"pay"}, learn.TrainConfig{
		DataDir:        dir,
		SteadyWindow:   7 * 24 * time.Hour,
		FallbackWindow: 1 * time.Hour,
		BucketSec:      300,
		Now:            time.UnixMilli(anchorMs),
	})
	if err != nil {
		t.Fatalf("train: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("expected 1 result, got %d", len(results))
	}
	r := results[0]
	if r.Skipped {
		t.Fatalf("expected pay to be trained, got skipped: %s", r.SkipReason)
	}
	if !r.Fallback {
		t.Fatalf("expected fallback=true with 2h data, got false")
	}
	if r.SampleN < 2 {
		t.Fatalf("expected at least 2 samples in 1h window, got %d", r.SampleN)
	}

	// File must be marked fallback too.
	path := filepath.Join(dir, "baseline_pay.json")
	payload, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read baseline: %v", err)
	}
	var bl learn.Baseline
	if err := json.Unmarshal(payload, &bl); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !bl.Fallback {
		t.Fatalf("json fallback: got false, want true")
	}
	// The fallback window is 1h, so the window must end at
	// anchorMs and start at anchorMs - 1h.
	if bl.WindowEnd != anchorMs {
		t.Fatalf("window_end: got %d, want %d", bl.WindowEnd, anchorMs)
	}
	expectedStart := anchorMs - int64(3600*1000)
	if bl.WindowStart != expectedStart {
		t.Fatalf("window_start: got %d, want %d", bl.WindowStart, expectedStart)
	}
}

// TestLearn_NoEventsYieldsSkipped asserts the absent-signal path:
// Train is asked about a biz_type that has zero events in the
// window. The result must be Skipped, no file written, and the
// other biz_type in the same call must still be trained.
func TestLearn_NoEventsYieldsSkipped(t *testing.T) {
	start := anchorMs - int64(7*24)*3600*1000
	end := anchorMs
	events := syntheticEvents("register", start, end, 60)
	st := makeStore(t, events)

	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	results, err := learn.Train(ctx, st, []string{"register", "ghost"}, learn.TrainConfig{
		DataDir:        dir,
		SteadyWindow:   7 * 24 * time.Hour,
		FallbackWindow: 1 * time.Hour,
		BucketSec:      300,
		Now:            time.UnixMilli(anchorMs),
	})
	if err != nil {
		t.Fatalf("train: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(results))
	}

	var reg, ghost *learn.TrainResult
	for i := range results {
		switch results[i].BizType {
		case "register":
			reg = &results[i]
		case "ghost":
			ghost = &results[i]
		}
	}
	if reg == nil {
		t.Fatalf("register result missing")
	}
	if reg.Skipped {
		t.Fatalf("register should be trained, got skipped: %s", reg.SkipReason)
	}
	if ghost == nil {
		t.Fatalf("ghost result missing")
	}
	if !ghost.Skipped {
		t.Fatalf("ghost should be skipped, got trained (median=%f mad=%f)", ghost.Median, ghost.MAD)
	}
	if ghost.SkipReason != "no events in window" {
		t.Fatalf("ghost skip reason: got %q, want %q", ghost.SkipReason, "no events in window")
	}

	// The ghost file must NOT exist.
	if _, err := os.Stat(filepath.Join(dir, "baseline_ghost.json")); !os.IsNotExist(err) {
		t.Fatalf("ghost baseline file should not exist, got err=%v", err)
	}
}

// TestLearn_ComputeMedianMAD asserts the math on a known
// distribution. Inputs: {1,2,3,4,5,6,7,8,9}. Median=5. MAD: each
// |xi-5| = {4,3,2,1,0,1,2,3,4}, median=2. Stddev = 1.4826*2 ≈ 2.9652.
// We allow a tiny floating-point tolerance.
func TestLearn_ComputeMedianMAD(t *testing.T) {
	samples := []float64{1, 2, 3, 4, 5, 6, 7, 8, 9}
	bl, err := learn.ComputeBaseline("test", samples, 300, 0, 1, false)
	if err != nil {
		t.Fatalf("compute: %v", err)
	}
	if math.Abs(bl.Median-5.0) > 1e-9 {
		t.Fatalf("median: got %f, want 5.0", bl.Median)
	}
	if math.Abs(bl.MAD-2.0) > 1e-9 {
		t.Fatalf("mad: got %f, want 2.0", bl.MAD)
	}
	expectedStddev := 1.4826 * 2.0
	if math.Abs(bl.StdDev-expectedStddev) > 1e-4 {
		t.Fatalf("stddev: got %f, want %f", bl.StdDev, expectedStddev)
	}
	if bl.SampleCount != 9 {
		t.Fatalf("sample_count: got %d, want 9", bl.SampleCount)
	}
	if bl.Fallback {
		t.Fatalf("fallback: got true, want false")
	}
}

// TestLearn_OutlierRobustness shows that a single 1000-count
// spike does not destroy the baseline — a 3-sigma burst on the
// next detection cycle will still stand out because median + MAD
// barely moves. This is the reason we picked median + MAD over
// mean + stddev.
func TestLearn_OutlierRobustness(t *testing.T) {
	// 19 normal samples around 10, plus 1 spike of 1000.
	samples := []float64{
		10, 10, 11, 9, 10, 11, 10, 9, 10, 11,
		10, 9, 10, 11, 10, 9, 10, 11, 10,
		1000, // the spike
	}
	bl, err := learn.ComputeBaseline("spike", samples, 300, 0, 1, false)
	if err != nil {
		t.Fatalf("compute: %v", err)
	}
	// Median of 20 sorted values is the average of the 10th and
	// 11th. Sorted: 9,9,9,9,10,10,10,10,10,10,10,10,10,11,11,11,11,11,11,1000.
	// 10th = 10, 11th = 10 → median = 10. The spike is the 20th
	// element, so it does NOT move the median.
	if bl.Median != 10 {
		t.Fatalf("median should be robust to a single spike: got %f, want 10", bl.Median)
	}
	// MAD stays small. The |xi - 10| values are 1 (for 9s and
	// 11s) and 0 (for 10s) and 990 (for 1000). After sorting the
	// deviations: 0 (x10), 1 (x9), 990. Median of deviations is
	// still 0 (the 10th element is the last 0).
	if bl.MAD > 1.0 {
		t.Fatalf("mad should stay small under a spike: got %f, want <= 1.0", bl.MAD)
	}
	// Stddev = 1.4826 * MAD; with MAD near 0 we floor at 1e-9.
	if bl.StdDev < 1e-9 {
		t.Fatalf("stddev floor: got %f, want >= 1e-9", bl.StdDev)
	}
}

// TestLearn_EmptySamplesRejected asserts the empty-input
// contract: ComputeBaseline returns ErrEmptyBaseline and the
// training stage must not persist an empty JSON.
func TestLearn_EmptySamplesRejected(t *testing.T) {
	_, err := learn.ComputeBaseline("nope", nil, 300, 0, 1, false)
	if err == nil {
		t.Fatal("expected error on empty input, got nil")
	}
	if err != learn.ErrEmptyBaseline {
		t.Fatalf("expected ErrEmptyBaseline, got %v", err)
	}
}

// TestLearn_LoadMissingReturnsZero asserts the loader's
// miss-is-not-an-error-of-omission contract: Detect calls
// LoadBaseline on every biz_type on startup. A missing file
// returns a Fallback=true Baseline so Detect knows to use the
// wider threshold rather than crash.
func TestLearn_LoadMissingReturnsZero(t *testing.T) {
	dir := t.TempDir()
	bl, err := learn.LoadBaseline(dir, "missing")
	if err == nil {
		t.Fatal("expected error for missing file, got nil")
	}
	if !bl.Fallback {
		t.Fatalf("expected fallback=true on missing file, got false")
	}
	if bl.BizType != "missing" {
		t.Fatalf("biz_type on miss: got %q, want %q", bl.BizType, "missing")
	}
}
