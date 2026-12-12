// Package learn — baseline.go: per-biz-type business-rate baseline.
//
// The HIS observability system tracks 4 event sources (HIS SQL, syslog,
// SNMP, webhook). For the rate axis (count / amount_total) the alert
// layer needs a robust reference of "normal" so it can call out 30%
// drops or 3-sigma spikes without paging on every small drift.
//
// The reference product (netdata) trains a per-metric baseline on the
// edge and feeds the same baseline into the detect stage. We follow
// the same shape: one Baseline per biz_type, persisted as JSON next
// to the SQLite store, with a clear fallback path for cold-start.
//
// Design choices (kept in one place so a reviewer can challenge them):
//   - Median + MAD instead of mean + stddev. Median is robust to the
//     very spikes we want to detect; a 3-sigma burst does not inflate
//     the baseline and then hide the next burst. MAD is the standard
//     robust spread estimator; 1.4826 * MAD is the consistent
//     estimator for the standard deviation under a normal model.
//   - Aggregate per (biz_type) over a 7-day sliding window, broken
//     into 5-minute buckets so a 30s collector with 14 days of data
//     yields 14*24*12 = 4032 samples per biz_type — enough for a
//     stable median without overwhelming RAM.
//   - Fallback for cold start: if fewer than 7d are available, use
//     the most recent hour of data and mark fallback=true. The
//     detect stage widens its z-score threshold to 4.0 in fallback
//     mode (see internal/detect; the flag is plumbed through JSON
//     so the alert layer can read it).
package learn

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// Baseline is the persisted shape for one biz_type. Field names are
// part of the contract — detect/ and alert/ read them by name.
//
// JSON tags are stable; do not rename without bumping a version key.
type Baseline struct {
	BizType     string  `json:"biz_type"`
	Median      float64 `json:"median"`        // count per 5-min bucket
	MAD         float64 `json:"mad"`           // median absolute deviation
	StdDev      float64 `json:"stddev"`        // 1.4826 * MAD, for z-score
	SampleCount int     `json:"sample_count"`  // buckets the baseline was built from
	WindowStart int64   `json:"window_start"`  // unix ms of oldest sample
	WindowEnd   int64   `json:"window_end"`    // unix ms of newest sample
	GeneratedAt int64   `json:"generated_at"`  // unix ms when the baseline was computed
	Fallback    bool    `json:"fallback"`      // true if <7d data (used 1h window)
	BucketSec   int     `json:"bucket_sec"`    // 300 = 5min
}

// ErrEmptyBaseline is returned when the input slice has no usable
// samples. The training stage must not write an empty baseline to
// disk; the detect stage must not use one. Callers should treat
// this as a non-fatal signal ("not enough data yet") and continue
// without a baseline until the next training pass.
var ErrEmptyBaseline = errors.New("learn: empty baseline (no samples)")

// ComputeBaseline takes per-bucket rate samples for one biz_type
// and returns the median + MAD. The input slice may be in any
// order; an internal copy is sorted. Empty input → ErrEmptyBaseline.
//
// bucketSec is recorded on the Baseline so detect/ can label the
// window. The caller (training.go) supplies the same value it used
// when bucketing so the two stages stay in lock-step.
//
// fallback is plumbed through unchanged; the training stage sets
// it based on the data span (<7d → true) so the caller does not
// have to compute it from windowStart/End.
func ComputeBaseline(bizType string, samples []float64, bucketSec int, windowStart, windowEnd int64, fallback bool) (Baseline, error) {
	if len(samples) == 0 {
		return Baseline{}, ErrEmptyBaseline
	}
	if bucketSec <= 0 {
		bucketSec = 300
	}

	// Defensive copy + sort; we mutate the slice only after copying.
	sorted := make([]float64, len(samples))
	copy(sorted, samples)
	sort.Float64s(sorted)

	median := medianFloat(sorted)
	mad := madFloat(sorted, median)

	// 1.4826 is the standard Gaussian-consistency correction so
	// that sigma ≈ stddev under a normal model. A raw MAD of 1.0
	// in a normal sample is the equivalent of 1.4826 stddev.
	stddev := 1.4826 * mad
	if stddev < 1e-9 {
		// Floor at 1e-9 so z-score never divides by zero on a
		// perfectly flat series. Anything below this is signal
		// noise, not a real distribution.
		stddev = 1e-9
	}

	return Baseline{
		BizType:     bizType,
		Median:      median,
		MAD:         mad,
		StdDev:      stddev,
		SampleCount: len(sorted),
		WindowStart: windowStart,
		WindowEnd:   windowEnd,
		GeneratedAt: time.Now().UnixMilli(),
		Fallback:    fallback,
		BucketSec:   bucketSec,
	}, nil
}

// PersistBaseline writes the baseline to <dataDir>/baseline_<biz>.json.
// The file is overwritten atomically (write-temp + rename) so a crash
// during training never leaves a half-written JSON for the detect
// stage to read. The biz_type is sanitized to filename-safe form
// (slashes / dots replaced with underscores) to keep the file path
// portable across Windows + Linux.
func PersistBaseline(dataDir string, b Baseline) error {
	if dataDir == "" {
		return errors.New("learn: dataDir is empty")
	}
	if b.BizType == "" {
		return errors.New("learn: baseline biz_type is empty")
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return fmt.Errorf("learn: mkdir: %w", err)
	}
	name := sanitizeBizForFilename(b.BizType) + ".json"
	finalPath := filepath.Join(dataDir, "baseline_"+name)
	tmpPath := finalPath + ".tmp"

	payload, err := json.MarshalIndent(b, "", "  ")
	if err != nil {
		return fmt.Errorf("learn: marshal: %w", err)
	}
	if err := os.WriteFile(tmpPath, payload, 0o644); err != nil {
		return fmt.Errorf("learn: write tmp: %w", err)
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("learn: rename: %w", err)
	}
	return nil
}

// LoadBaseline reads a baseline file written by PersistBaseline. The
// detect stage calls this on startup and every training pass. The
// zero value (with Fallback=true and SampleCount=0) is returned on
// a missing file so the caller can decide whether to fall back to
// a hard-coded threshold or skip detection entirely.
func LoadBaseline(dataDir, bizType string) (Baseline, error) {
	if dataDir == "" || bizType == "" {
		return Baseline{Fallback: true}, errors.New("learn: dataDir and bizType are required")
	}
	name := sanitizeBizForFilename(bizType) + ".json"
	path := filepath.Join(dataDir, "baseline_"+name)
	payload, err := os.ReadFile(path)
	if err != nil {
		return Baseline{BizType: bizType, Fallback: true}, err
	}
	var b Baseline
	if err := json.Unmarshal(payload, &b); err != nil {
		return Baseline{BizType: bizType, Fallback: true}, fmt.Errorf("learn: unmarshal: %w", err)
	}
	return b, nil
}

// --- helpers ---

// medianFloat returns the median of a sorted float64 slice. The
// caller is responsible for sorting. For even-length inputs the
// average of the two middle values is returned.
func medianFloat(sorted []float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	if n%2 == 1 {
		return sorted[n/2]
	}
	return 0.5 * (sorted[n/2-1] + sorted[n/2])
}

// madFloat returns the median absolute deviation around the given
// median. Standard robust-spread formula: MAD = median(|xi - median|).
func madFloat(sorted []float64, med float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	diffs := make([]float64, n)
	for i, v := range sorted {
		diffs[i] = math.Abs(v - med)
	}
	sort.Float64s(diffs)
	return medianFloat(diffs)
}

// sanitizeBizForFilename replaces characters that are unsafe in a
// filename with underscores. biz_types in the spec are short
// lowercase ASCII (register/pay/dispense/admit/heartbeat/...), but
// the schema allows any non-empty value, so we must be defensive.
func sanitizeBizForFilename(biz string) string {
	out := make([]byte, 0, len(biz))
	for i := 0; i < len(biz); i++ {
		c := biz[i]
		switch {
		case c >= 'a' && c <= 'z',
			c >= 'A' && c <= 'Z',
			c >= '0' && c <= '9',
			c == '-' || c == '_':
			out = append(out, c)
		default:
			out = append(out, '_')
		}
	}
	if len(out) == 0 {
		return "unknown"
	}
	return string(out)
}
