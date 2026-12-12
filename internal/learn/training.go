// Package learn — training.go: read events from the store, bucket
// them by biz_type + 5-minute window, hand the buckets to
// ComputeBaseline, persist the result, and report.
//
// This is the Learn stage in the 9-stage main path
// (Collect→Store→Learn→Detect→Check→Stream→Archive→Query→Score).
// The Detect stage (internal/detect) reads the JSON written here.
//
// Contract (called out for reviewers and the bootstrap module):
//   - Training runs on a timer (typically hourly) AND on demand via
//     the /api/relearn HTTP route. The same Train function is the
//     single entry point for both, so cold-start and steady-state
//     are not two different code paths.
//   - The 7-day window is the spec's minimum for a non-fallback
//     baseline. If the store contains less than 7d, training
//     switches to a 1-hour window and marks Baseline.Fallback=true.
//     Detect widens its z-score threshold in that mode.
//   - Empty buckets (no events for a biz_type in the window) are
//     excluded — a 0 in a 5-minute slice is real signal, not a
//     missing sample. We only count buckets that had at least one
//     event.
//   - "7d" and "1h" are config knobs via TrainConfig. The default
//     values match spec.md §3.
package learn

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"his-ops-observatory/internal/store"
)

// TrainConfig is the set of knobs the bootstrap module passes in.
// All durations are relative to "now" computed at Train entry, so a
// long Train call cannot drift the window end past the call time.
type TrainConfig struct {
	// DataDir is where baseline_<biz>.json is written. Usually
	// the same directory that holds the SQLite file.
	DataDir string

	// SteadyWindow is the sliding window for the full 7d
	// baseline. Default: 7 * 24h.
	SteadyWindow time.Duration

	// FallbackWindow is the sliding window used when the store
	// contains less than SteadyWindow of data. Default: 1h.
	FallbackWindow time.Duration

	// BucketSec is the width of the rate buckets. Default: 300s.
	// All biz_types share the same bucket width; detect assumes
	// the same value.
	BucketSec int

	// Now is the anchor for the window. Zero → time.Now().
	Now time.Time

	// Logger is the structured logger to write progress to. nil
	// → slog.Default().
	Logger *slog.Logger
}

// TrainResult is the per-biz_type outcome of one training pass. The
// caller (bootstrap / API handler) can serialize this as JSON for
// /api/relearn or use it to decide whether to push a fresh alert.
type TrainResult struct {
	BizType    string `json:"biz_type"`
	SampleN    int    `json:"sample_count"`
	Median     float64 `json:"median"`
	MAD        float64 `json:"mad"`
	Fallback   bool   `json:"fallback"`
	Skipped    bool   `json:"skipped"`
	SkipReason string `json:"skip_reason,omitempty"`
	BaselinePath string `json:"baseline_path"`
}

// Train reads events from the store, computes a baseline per
// biz_type, persists each, and returns a per-biz_type result slice.
//
// bizTypes filters which biz_types get a baseline. Empty means "all
// biz_types present in the window". A biz_type that has zero
// events in the window gets a Skipped result with reason "no events"
// and is NOT written to disk — the absence of a file is itself the
// signal that we have no signal yet.
//
// The function is concurrency-safe across callers (different
// TrainConfig instances) but a single TrainResult slice is shared
// for one call only. Two parallel Train calls on the same store
// are safe because (a) the store handles concurrent reads, (b) the
// per-biz_type JSON write is atomic via PersistBaseline's
// write-temp + rename, and (c) the output map is local.
func Train(ctx context.Context, st *store.Store, bizTypes []string, cfg TrainConfig) ([]TrainResult, error) {
	if st == nil {
		return nil, fmt.Errorf("learn: store is nil")
	}
	if cfg.DataDir == "" {
		return nil, fmt.Errorf("learn: DataDir is empty")
	}
	if cfg.SteadyWindow <= 0 {
		cfg.SteadyWindow = 7 * 24 * time.Hour
	}
	if cfg.FallbackWindow <= 0 {
		cfg.FallbackWindow = 1 * time.Hour
	}
	if cfg.BucketSec <= 0 {
		cfg.BucketSec = 300
	}
	if cfg.Now.IsZero() {
		cfg.Now = time.Now()
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	nowMs := cfg.Now.UnixMilli()
	steadyStartMs := nowMs - cfg.SteadyWindow.Milliseconds()

	// Discover biz_types if not given. Querying DISTINCT avoids
	// pulling every event when only a few biz_types are active.
	if len(bizTypes) == 0 {
		discovered, err := distinctBizTypes(ctx, st.Conn(), steadyStartMs, nowMs)
		if err != nil {
			return nil, fmt.Errorf("learn: list biz_types: %w", err)
		}
		bizTypes = discovered
		logger.Info("learn.discover_biz_types", "count", len(bizTypes), "window_start", steadyStartMs, "window_end", nowMs)
	}
	if len(bizTypes) == 0 {
		logger.Info("learn.no_biz_types_in_window", "window_start", steadyStartMs, "window_end", nowMs)
		return nil, nil
	}

	// Pull all events in the steady window once, then bucket by
	// biz_type in memory. 7d * (4 sources) at 1 sample / 30s =
	// ~80k rows worst case; the 5-min bucket count per biz_type
	// is at most 14*24*12 = 4032. This is well within RAM for a
	// single-process observability tool and avoids per-biz_type
	// SQL roundtrips.
	rows, err := queryEventsInRange(ctx, st.Conn(), steadyStartMs, nowMs)
	if err != nil {
		return nil, fmt.Errorf("learn: query events: %w", err)
	}
	logger.Info("learn.fetched_events", "rows", len(rows), "window_start", steadyStartMs, "window_end", nowMs)

	// Group by biz_type. Sort the result slice for stable output.
	grouped := groupByBizType(rows)
	for biz := range grouped {
		sort.Slice(grouped[biz], func(i, j int) bool { return grouped[biz][i].TsMs < grouped[biz][j].TsMs })
	}

	results := make([]TrainResult, 0, len(bizTypes))
	for _, biz := range bizTypes {
		evs, ok := grouped[biz]
		if !ok || len(evs) == 0 {
			results = append(results, TrainResult{
				BizType:    biz,
				Skipped:    true,
				SkipReason: "no events in window",
			})
			logger.Info("learn.skip", "biz_type", biz, "reason", "no events")
			continue
		}

		// Decide window: use full steady window only if the
		// oldest event in the window is at least SteadyWindow
		// old. Otherwise the store does not have enough data and
		// we fall back to the most recent FallbackWindow of
		// events.
		oldestMs := evs[0].TsMs
		fallback := (nowMs - oldestMs) < cfg.SteadyWindow.Milliseconds()
		cutoffMs := nowMs - cfg.SteadyWindow.Milliseconds()
		used := evs
		if fallback {
			cutoffMs = nowMs - cfg.FallbackWindow.Milliseconds()
			// Filter to the fallback window.
			used = used[:0]
			for _, e := range evs {
				if e.TsMs >= cutoffMs {
					used = append(used, e)
				}
			}
			if len(used) == 0 {
				results = append(results, TrainResult{
					BizType:    biz,
					Skipped:    true,
					SkipReason: "no events in fallback window",
				})
				continue
			}
		}

		samples := bucketRates(used, cfg.BucketSec, cutoffMs, nowMs)
		if len(samples) == 0 {
			results = append(results, TrainResult{
				BizType:    biz,
				Skipped:    true,
				SkipReason: "no non-empty buckets",
			})
			logger.Info("learn.skip", "biz_type", biz, "reason", "no non-empty buckets", "samples", len(used))
			continue
		}

		bl, err := ComputeBaseline(biz, samples, cfg.BucketSec, cutoffMs, nowMs, fallback)
		if err != nil {
			results = append(results, TrainResult{
				BizType:    biz,
				Skipped:    true,
				SkipReason: "compute: " + err.Error(),
			})
			logger.Warn("learn.compute_failed", "biz_type", biz, "err", err)
			continue
		}

		if err := PersistBaseline(cfg.DataDir, bl); err != nil {
			return results, fmt.Errorf("learn: persist %s: %w", biz, err)
		}

		logger.Info("learn.trained",
			"biz_type", biz,
			"sample_count", bl.SampleCount,
			"median", bl.Median,
			"mad", bl.MAD,
			"stddev", bl.StdDev,
			"fallback", bl.Fallback,
			"path", filepath.Join(cfg.DataDir, "baseline_"+sanitizeBizForFilename(biz)+".json"),
		)

		results = append(results, TrainResult{
			BizType:      biz,
			SampleN:      bl.SampleCount,
			Median:       bl.Median,
			MAD:          bl.MAD,
			Fallback:     bl.Fallback,
			BaselinePath: filepath.Join(cfg.DataDir, "baseline_"+sanitizeBizForFilename(biz)+".json"),
		})
	}

	// Stable order: sort by biz_type so the API response and
	// /api/relearn output are reproducible.
	sort.Slice(results, func(i, j int) bool { return results[i].BizType < results[j].BizType })
	return results, nil
}

// DistinctBizTypes is a thin wrapper used by the /api/baseline
// endpoint. It runs the same DISTINCT query Train uses internally.
func DistinctBizTypes(ctx context.Context, st *store.Store, sinceMs, untilMs int64) ([]string, error) {
	if st == nil {
		return nil, fmt.Errorf("learn: store is nil")
	}
	return distinctBizTypes(ctx, st.Conn(), sinceMs, untilMs)
}

// --- private helpers ---

// distinctBizTypes returns the sorted list of biz_types that have
// at least one event in [sinceMs, untilMs). Empty if no events.
func distinctBizTypes(ctx context.Context, db *sql.DB, sinceMs, untilMs int64) ([]string, error) {
	if db == nil {
		return nil, fmt.Errorf("learn: db is nil")
	}
	const q = `
SELECT DISTINCT biz_type
FROM events
WHERE ts_ms >= ? AND ts_ms < ?
  AND biz_type <> ''
ORDER BY biz_type
`
	rows, err := db.QueryContext(ctx, q, sinceMs, untilMs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var b string
		if err := rows.Scan(&b); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// queryEventsInRange returns the columns Train needs in the given
// range, ordered by ts_ms. We avoid SELECT * so the row scan only
// allocates the fields we actually bucket on.
func queryEventsInRange(ctx context.Context, db *sql.DB, sinceMs, untilMs int64) ([]store.Event, error) {
	if db == nil {
		return nil, fmt.Errorf("learn: db is nil")
	}
	const q = `
SELECT source, biz_type, count, amount_total, device_id,
       ts_ms, seq, machine_id, raw
FROM events
WHERE ts_ms >= ? AND ts_ms < ?
ORDER BY ts_ms ASC
`
	rows, err := db.QueryContext(ctx, q, sinceMs, untilMs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []store.Event{}
	for rows.Next() {
		var e store.Event
		if err := rows.Scan(
			&e.Source, &e.BizType, &e.Count, &e.AmountTotal,
			&e.DeviceID, &e.TsMs, &e.Seq, &e.MachineID, &e.Raw,
		); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// groupByBizType partitions events by their biz_type. Returns a
// map keyed by biz_type; values are not sorted.
func groupByBizType(rows []store.Event) map[string][]store.Event {
	out := make(map[string][]store.Event, 8)
	for _, e := range rows {
		if e.BizType == "" {
			continue
		}
		out[e.BizType] = append(out[e.BizType], e)
	}
	return out
}

// bucketRates groups events into fixed-width time buckets and
// returns the per-bucket rate (count sum / amount_total sum).
// count is summed because a single 5-min bucket may contain
// multiple ingest events (one per collector source); summing the
// counts gives the total business volume in that slice.
//
// Empty buckets are dropped — a 5-min slice with no events is
// "no data" and is not the same as "rate=0". Detect treats them
// as missing, not as a 100% drop.
func bucketRates(events []store.Event, bucketSec int, startMs, endMs int64) []float64 {
	if len(events) == 0 || bucketSec <= 0 {
		return nil
	}
	bucketMs := int64(bucketSec) * 1000
	// Use a map keyed by bucket start. Build first, then flatten.
	type acc struct {
		count int64
	}
	buckets := make(map[int64]*acc, 64)
	for _, e := range events {
		if e.TsMs < startMs || e.TsMs >= endMs {
			continue
		}
		b := (e.TsMs / bucketMs) * bucketMs
		a, ok := buckets[b]
		if !ok {
			a = &acc{}
			buckets[b] = a
		}
		a.count += e.Count
	}
	if len(buckets) == 0 {
		return nil
	}
	// Flatten and sort so the slice has a stable order for any
	// future test that wants to compare rates bucket-by-bucket.
	starts := make([]int64, 0, len(buckets))
	for k := range buckets {
		starts = append(starts, k)
	}
	sort.Slice(starts, func(i, j int) bool { return starts[i] < starts[j] })
	out := make([]float64, 0, len(starts))
	for _, k := range starts {
		out = append(out, float64(buckets[k].count))
	}
	return out
}

// FormatResult is a small convenience for the bootstrap layer /
// tests that want to render TrainResult as a one-line summary.
// Kept here so the JSON shape stays the contract and the human
// label is a derived concern.
func FormatResult(r TrainResult) string {
	if r.Skipped {
		return fmt.Sprintf("%s: SKIPPED (%s)", r.BizType, r.SkipReason)
	}
	flag := ""
	if r.Fallback {
		flag = " [fallback 1h]"
	}
	return fmt.Sprintf("%s: n=%d median=%.2f mad=%.2f%s",
		r.BizType, r.SampleN, r.Median, r.MAD, flag)
}

// joinBizList formats a biz_type list for slog attributes without
// panicking on nil.
func joinBizList(xs []string) string {
	if len(xs) == 0 {
		return "(none)"
	}
	return strings.Join(xs, ",")
}
