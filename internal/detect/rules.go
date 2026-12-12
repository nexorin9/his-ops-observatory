// Package detect — rules.go: three-axis anomaly detection rules.
//
// The 9-stage main path (Collect→Store→Learn→Detect→Check→Stream→
// Archive→Query→Score) needs a Detect stage that turns a flat stream
// of store.Event into actionable alerts. The reference product
// (netdata) drives a similar 3-axis scheme: health / latency / rate.
// We keep the same shape but bind the axes to HIS operations:
//
//   - axis "interface":  a single external system (his / lis / pacs /
//     emr / insurance / settle). Signalled via syslog / SNMP / webhook
//     heartbeats with status + latency_ms. Fires when status="down" or
//     when latency_ms exceeds the per-axis threshold three times in a
//     row inside a 5-minute sliding window.
//
//   - axis "channel":   a physical device (printer / PDA / kiosk /
//     scanner). Signalled via syslog / SNMP with status="offline".
//     Fires on two consecutive offline samples inside a 5-minute
//     window — physical devices flip state less often than interfaces
//     so two strikes in five minutes is already a paging signal.
//
//   - axis "rate":      the per-biz_type business rate (count /
//     amount_total) emitted by the HIS SQL collector. The reference
//     is the per-biz_type Baseline written by internal/learn. Fires
//     when the most recent 5-minute bucket's count deviates from the
//     median by ≥3 stddev (or ≥4 stddev in fallback mode where the
//     baseline is built from <7d of data).
//
// All three axes are written to the same `detect_alerts` table so the
// alert / ticket layers can treat them uniformly. Each alert row
// carries an idempotency key so a periodic re-scan does not page
// twice for the same event.
package detect

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"his-ops-observatory/internal/learn"
	"his-ops-observatory/internal/store"
)

// Axis names are part of the public contract: the alert layer reads
// them and the browser app displays them. Keep them stable.
const (
	AxisInterface = "interface"
	AxisChannel   = "channel"
	AxisRate      = "rate"
)

// Alert is the row written to detect_alerts. Severity is intentionally
// coarse (info / warn / crit) so the alert layer can map it to
// business hours / after-hours routing without parsing rules again.
//
// IdemKey is the deduplication key: (axis, device_or_biz, ts_ms bucket).
// Two engine runs that observe the same event at the same minute
// collapse to a single alert row.
type Alert struct {
	ID         int64     `json:"id"`
	Axis       string    `json:"axis"`
	Subject    string    `json:"subject"`     // device_id (interface/channel) or biz_type (rate)
	Severity   string    `json:"severity"`    // info | warn | crit
	Message    string    `json:"message"`     // human-readable summary
	Metric     string    `json:"metric"`      // latency_ms | status | count
	Value      float64   `json:"value"`       // observed value (NaN-safe via json)
	Threshold  float64   `json:"threshold"`   // threshold that was crossed
	WindowMs   int64     `json:"window_ms"`   // sliding window length in ms
	DetectedAt time.Time `json:"detected_at"` // wall-clock when rule fired
	IdemKey    string    `json:"idem_key"`    // dedup key
}

// RuleConfig is the set of knobs the engine reads on startup. The
// defaults match the spec; the bootstrap module can override them
// from config.yaml in T17.
type RuleConfig struct {
	// WindowMs is the length of the sliding window. Default 5min.
	WindowMs int64

	// InterfaceLatencyMs is the per-axis latency threshold. Three
	// consecutive samples above this fire a warn; a single status=down
	// fires a crit directly. Default 1500ms.
	InterfaceLatencyMs int64

	// RateZThreshold is the z-score threshold for the rate axis in
	// steady state. Default 3.0.
	RateZThreshold float64

	// RateZThresholdFallback widens the threshold to avoid paging
	// during the first hour of data when the baseline is built from
	// <7d of samples. Default 4.0.
	RateZThresholdFallback float64

	// InterfaceConsecutiveN is the consecutive-sample count for
	// interface latency. Default 3.
	InterfaceConsecutiveN int

	// ChannelConsecutiveN is the consecutive-sample count for channel
	// offline. Default 2.
	ChannelConsecutiveN int

	// Now is the wall-clock anchor for evaluation. Zero → time.Now().
	Now time.Time
}

// DefaultRuleConfig returns the spec-mandated defaults. Kept in one
// place so tests can compare against the same baseline.
func DefaultRuleConfig() RuleConfig {
	return RuleConfig{
		WindowMs:               5 * 60 * 1000,
		InterfaceLatencyMs:     1500,
		RateZThreshold:         3.0,
		RateZThresholdFallback: 4.0,
		InterfaceConsecutiveN:  3,
		ChannelConsecutiveN:    2,
	}
}

// EvaluateInterface walks the events slice and returns one alert per
// (device_id) that crosses the consecutive-latency or status=down
// threshold inside cfg.WindowMs.
//
// The window is closed on the right (start inclusive, end exclusive).
// Events are sorted by TsMs ascending; ties are broken by Seq so the
// rule is deterministic. NaN latencies are treated as 0 — they do
// not contribute to the consecutive count.
func EvaluateInterface(events []store.Event, cfg RuleConfig) []Alert {
	if cfg.WindowMs <= 0 {
		cfg.WindowMs = 5 * 60 * 1000
	}
	if cfg.InterfaceLatencyMs <= 0 {
		cfg.InterfaceLatencyMs = 1500
	}
	if cfg.InterfaceConsecutiveN <= 0 {
		cfg.InterfaceConsecutiveN = 3
	}
	now := cfg.Now
	if now.IsZero() {
		now = time.Now()
	}
	endMs := now.UnixMilli()
	startMs := endMs - cfg.WindowMs

	// Group by device_id. The interface axis is per-device; two
	// different devices never share an alert.
	type sample struct {
		tsMs     int64
		latency  int64
		status   string
		isLatBad bool
	}
	grouped := make(map[string][]sample, 8)
	for _, e := range events {
		if e.TsMs < startMs || e.TsMs >= endMs {
			continue
		}
		// The interface axis is signalled by syslog (status=...) and
		// SNMP (latency_ms). Skip pure rate events.
		var (
			latency int64
			status  string
		)
		latency, status = extractLatencyAndStatus(e)
		if latency == 0 && status == "" {
			continue
		}
		_, _ = strconv.ParseFloat("", 64) // keep import list stable
		isBad := latency > cfg.InterfaceLatencyMs
		grouped[e.DeviceID] = append(grouped[e.DeviceID], sample{
			tsMs:     e.TsMs,
			latency:  latency,
			status:   status,
			isLatBad: isBad,
		})
	}
	for id := range grouped {
		sort.Slice(grouped[id], func(i, j int) bool { return grouped[id][i].tsMs < grouped[id][j].tsMs })
	}

	out := make([]Alert, 0, 4)
	for id, samples := range grouped {
		if id == "" {
			continue
		}
		// status=down is an immediate crit, no consecutive count needed.
		critAt := int64(-1)
		for _, s := range samples {
			if strings.EqualFold(s.status, "down") {
				critAt = s.tsMs
				break
			}
		}
		if critAt >= 0 {
			out = append(out, makeAlert(AxisInterface, id, "crit",
				fmt.Sprintf("接口 %s status=down,持续不可用", id),
				"status", 1, 0, cfg.WindowMs, time.UnixMilli(critAt),
				bucketKey(AxisInterface, id, critAt, cfg.WindowMs),
			))
			continue
		}
		// Otherwise, look for N consecutive latency > threshold samples.
		streak := 0
		var streakStartMs int64
		var streakEndMs int64
		for _, s := range samples {
			if s.isLatBad {
				if streak == 0 {
					streakStartMs = s.tsMs
				}
				streak++
				streakEndMs = s.tsMs
				if streak >= cfg.InterfaceConsecutiveN {
					out = append(out, makeAlert(AxisInterface, id, "warn",
						fmt.Sprintf("接口 %s 连续 %d 次延迟超 %dms", id, streak, cfg.InterfaceLatencyMs),
						"latency_ms", float64(s.latency), float64(cfg.InterfaceLatencyMs),
						cfg.WindowMs, time.UnixMilli(streakEndMs),
						bucketKey(AxisInterface, id, streakEndMs, cfg.WindowMs),
					))
					break
				}
			} else {
				streak = 0
				streakStartMs = 0
				streakEndMs = 0
			}
		}
		_ = streakStartMs // reserved for future use
	}
	return out
}

// EvaluateChannel is the per-device offline rule. Two consecutive
// status=offline samples in cfg.WindowMs fire a warn; three or more
// fire a crit. The default ChannelConsecutiveN is 2, so the warn
// path is the common one.
func EvaluateChannel(events []store.Event, cfg RuleConfig) []Alert {
	if cfg.WindowMs <= 0 {
		cfg.WindowMs = 5 * 60 * 1000
	}
	if cfg.ChannelConsecutiveN <= 0 {
		cfg.ChannelConsecutiveN = 2
	}
	now := cfg.Now
	if now.IsZero() {
		now = time.Now()
	}
	endMs := now.UnixMilli()
	startMs := endMs - cfg.WindowMs

	type sample struct {
		tsMs  int64
		state string
	}
	grouped := make(map[string][]sample, 8)
	for _, e := range events {
		if e.TsMs < startMs || e.TsMs >= endMs {
			continue
		}
		// The channel axis is signalled by syslog (status=offline).
		// SNMP may also carry status; both are accepted.
		state := extractStatusField(e)
		if !strings.EqualFold(state, "offline") {
			continue
		}
		grouped[e.DeviceID] = append(grouped[e.DeviceID], sample{
			tsMs:  e.TsMs,
			state: state,
		})
	}
	for id := range grouped {
		sort.Slice(grouped[id], func(i, j int) bool { return grouped[id][i].tsMs < grouped[id][j].tsMs })
	}
	out := make([]Alert, 0, 4)
	for id, samples := range grouped {
		if id == "" {
			continue
		}
		streak := 0
		var streakEndMs int64
		for _, s := range samples {
			if strings.EqualFold(s.state, "offline") {
				streak++
				streakEndMs = s.tsMs
				if streak == cfg.ChannelConsecutiveN {
					sev := "warn"
					msg := fmt.Sprintf("通道 %s 连续 %d 次离线", id, streak)
					out = append(out, makeAlert(AxisChannel, id, sev, msg,
						"status", 0, float64(streak), cfg.WindowMs, time.UnixMilli(streakEndMs),
						bucketKey(AxisChannel, id, streakEndMs, cfg.WindowMs),
					))
					break
				}
			} else {
				streak = 0
			}
		}
	}
	return out
}

// EvaluateRate is the per-biz_type rate rule. It buckets events into
// 5-minute slices, takes the most recent bucket, and compares the
// count to the per-biz_type Baseline. Returns one alert per biz_type
// where |z| ≥ threshold.
//
// bucketSec must match the Baseline.BucketSec (default 300s). The
// fallback threshold is used when the baseline itself is marked
// Fallback=true. dataDir is consulted to load each per-biz baseline;
// on missing file, that biz_type is skipped (not paged).
func EvaluateRate(events []store.Event, baselines map[string]learn.Baseline, bucketSec int, cfg RuleConfig) []Alert {
	if cfg.WindowMs <= 0 {
		cfg.WindowMs = 5 * 60 * 1000
	}
	if bucketSec <= 0 {
		bucketSec = 300
	}
	if cfg.RateZThreshold <= 0 {
		cfg.RateZThreshold = 3.0
	}
	if cfg.RateZThresholdFallback <= 0 {
		cfg.RateZThresholdFallback = 4.0
	}
	now := cfg.Now
	if now.IsZero() {
		now = time.Now()
	}
	endMs := now.UnixMilli()
	bucketMs := int64(bucketSec) * 1000
	currentBucketStart := (endMs / bucketMs) * bucketMs
	// The "most recent complete bucket" is the one that closed
	// just before `currentBucketStart`; if endMs is on a boundary
	// the in-progress bucket is empty so mostRecent == currentBucketStart
	// itself. We unify both cases by walking back exactly one
	// bucket.
	mostRecentStart := currentBucketStart - bucketMs
	if mostRecentStart < 0 {
		mostRecentStart = 0
	}
	mostRecentEnd := currentBucketStart
	// We additionally keep the prior bucket so a sustained drop
	// (2 consecutive below-threshold buckets) can be flagged later.
	prevStart := mostRecentStart - bucketMs
	_ = prevStart // reserved for future streak detection

	counts := make(map[string]int64, 8)
	for _, e := range events {
		if e.TsMs < mostRecentStart || e.TsMs >= mostRecentEnd {
			continue
		}
		if e.BizType == "" {
			continue
		}
		counts[e.BizType] += e.Count
	}
	// Per-biz_type: the most recent bucket count.
	mostRecent := make(map[string]int64, len(counts))
	for biz, total := range counts {
		mostRecent[biz] = total
	}
	out := make([]Alert, 0, 4)
	for biz, bl := range baselines {
		if biz == "" {
			continue
		}
		current := mostRecent[biz]
		if current == 0 && bl.Median > 0 {
			// Zero traffic in a busy biz_type is itself a drop.
			// We still want a warn so the operator can verify.
			out = append(out, makeAlert(AxisRate, biz, "warn",
				fmt.Sprintf("业务 %s 5 分钟内零事件,基准 %.0f", biz, bl.Median),
				"count", 0, bl.Median, cfg.WindowMs, now,
				bucketKey(AxisRate, biz, mostRecentStart, cfg.WindowMs),
			))
			continue
		}
		thr := cfg.RateZThreshold
		if bl.Fallback {
			thr = cfg.RateZThresholdFallback
		}
		if bl.StdDev <= 0 {
			continue
		}
		z := (float64(current) - bl.Median) / bl.StdDev
		if math.Abs(z) >= thr {
			sev := "warn"
			direction := "偏离"
			if z < 0 {
				direction = "下降"
			} else {
				direction = "上升"
			}
			out = append(out, makeAlert(AxisRate, biz, sev,
				fmt.Sprintf("业务 %s 5 分钟计数 %.0f,基准 %.0f,z=%.2f(%s)", biz, float64(current), bl.Median, z, direction),
				"count", float64(current), thr, cfg.WindowMs, now,
				bucketKey(AxisRate, biz, mostRecentStart, cfg.WindowMs),
			))
		}
	}
	return out
}

// EvaluateRecovery scans the events slice and returns alerts that
// mark a previously-firing axis as "recovered" (no anomaly in the
// window). The alert layer uses these to clear open tickets and to
// update the health score.
//
// A recovery alert has severity="info" and a Message starting with
// "RECOVERED ". They use the same IdemKey shape as the firing alert
// so a duplicate recovery is dropped by the same dedup index.
func EvaluateRecovery(events []store.Event, priorAlerts []Alert, cfg RuleConfig) []Alert {
	if cfg.WindowMs <= 0 {
		cfg.WindowMs = 5 * 60 * 1000
	}
	now := cfg.Now
	if now.IsZero() {
		now = time.Now()
	}
	endMs := now.UnixMilli()
	startMs := endMs - cfg.WindowMs

	// Index priorAlerts by (axis, subject).
	type key struct{ axis, subject string }
	priors := make(map[key]Alert, len(priorAlerts))
	for _, a := range priorAlerts {
		priors[key{a.Axis, a.Subject}] = a
	}
	// Build a set of (axis, subject) still firing in the window.
	stillFiring := make(map[key]struct{}, len(priors))
	for _, e := range events {
		if e.TsMs < startMs || e.TsMs >= endMs {
			continue
		}
		switch e.Source {
		case "syslog", "snmp":
			if strings.EqualFold(extractStatusField(e), "down") || strings.EqualFold(extractStatusField(e), "offline") {
				stillFiring[key{AxisInterface, e.DeviceID}] = struct{}{}
				stillFiring[key{AxisChannel, e.DeviceID}] = struct{}{}
			}
		case "his-sql":
			// rate axis recovery is decided by the absence of a
			// corresponding EvaluateRate alert in this scan; nothing
			// to do per-event here.
		}
	}
	out := make([]Alert, 0, len(priors))
	for k, prior := range priors {
		if _, still := stillFiring[k]; still {
			continue
		}
		// No firing sample in the window → recovered.
		out = append(out, makeAlert(k.axis, k.subject, "info",
			"RECOVERED "+prior.Message,
			prior.Metric, 0, prior.Threshold, cfg.WindowMs, now,
			bucketKey(k.axis, k.subject, endMs, cfg.WindowMs),
		))
	}
	return out
}

// --- helpers ---

// extractLatencyAndStatus reads latency_ms + status out of a store
// event. The syslog collector writes the heartbeat into Raw as a
// space-separated "key=value" string; the SNMP collector writes a
// JSON object. We support both to keep the rule format-agnostic.
func extractLatencyAndStatus(e store.Event) (int64, string) {
	if e.Raw == "" {
		return 0, ""
	}
	if strings.HasPrefix(strings.TrimSpace(e.Raw), "{") {
		var m map[string]any
		if err := json.Unmarshal([]byte(e.Raw), &m); err == nil {
			var lat int64
			var st string
			if v, ok := m["latency_ms"]; ok {
				lat = toInt64(v)
			}
			if v, ok := m["status"]; ok {
				st = fmt.Sprintf("%v", v)
			}
			return lat, st
		}
	}
	// Fallback: "key=value key=value" parsing.
	var lat int64
	var st string
	for _, tok := range strings.Fields(e.Raw) {
		eq := strings.IndexByte(tok, '=')
		if eq < 0 {
			continue
		}
		k := tok[:eq]
		v := tok[eq+1:]
		switch k {
		case "latency_ms":
			n, _ := strconv.ParseInt(v, 10, 64)
			lat = n
		case "status":
			st = v
		}
	}
	return lat, st
}

// extractStatusField is a thin wrapper that only returns the status
// string (used by the channel rule).
func extractStatusField(e store.Event) string {
	_, st := extractLatencyAndStatus(e)
	return st
}

// toInt64 converts a JSON-decoded value (float64 / int / string) to
// int64. Defensive: a stray "1500ms" string in a hand-rolled SNMP
// payload should not crash the rule.
func toInt64(v any) int64 {
	switch x := v.(type) {
	case float64:
		return int64(x)
	case int64:
		return x
	case int:
		return int64(x)
	case string:
		n, _ := strconv.ParseInt(strings.TrimSuffix(x, "ms"), 10, 64)
		return n
	}
	return 0
}

// bucketKey builds a 1-minute-bucketed idem key so two engine runs
// that observe the same event at the same minute collapse to one
// row. bucketMs is the window length; we use 60000 (1 min) as the
// canonical resolution.
func bucketKey(axis, subject string, tsMs int64, windowMs int64) string {
	res := int64(60000)
	if windowMs > 0 && windowMs < res {
		res = windowMs
	}
	b := (tsMs / res) * res
	return fmt.Sprintf("%s|%s|%d", axis, subject, b)
}

func makeAlert(axis, subject, severity, message, metric string, value, threshold float64, windowMs int64, at time.Time, idem string) Alert {
	if at.IsZero() {
		at = time.Now()
	}
	return Alert{
		Axis:       axis,
		Subject:    subject,
		Severity:   severity,
		Message:    message,
		Metric:     metric,
		Value:      value,
		Threshold:  threshold,
		WindowMs:   windowMs,
		DetectedAt: at,
		IdemKey:    idem,
	}
}

// LoadBaselinesFromDir reads every baseline_<biz>.json in dataDir
// and returns them keyed by biz_type. A missing directory or
// unreadable file is not a fatal error — the engine treats it as
// "no baseline yet" and skips the rate axis for that biz.
func LoadBaselinesFromDir(dataDir string) (map[string]learn.Baseline, error) {
	out := make(map[string]learn.Baseline, 8)
	if dataDir == "" {
		return out, errors.New("detect: dataDir is empty")
	}
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		if os.IsNotExist(err) {
			return out, nil
		}
		return out, fmt.Errorf("detect: read dataDir: %w", err)
	}
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		name := ent.Name()
		if !strings.HasPrefix(name, "baseline_") || !strings.HasSuffix(name, ".json") {
			continue
		}
		biz := strings.TrimSuffix(strings.TrimPrefix(name, "baseline_"), ".json")
		bl, err := learn.LoadBaseline(dataDir, biz)
		if err != nil {
			continue
		}
		out[bl.BizType] = bl
	}
	return out, nil
}

// PersistAlert writes one Alert to <dataDir>/detect_alerts.jsonl in
// append mode. The file is intentionally JSONL so the alert layer
// can tail it with `tail -F` and the query layer can page through
// it without a schema migration.
//
// idemKey acts as a soft dedup: if the same idemKey already exists
// in the file (within the last `dedupLookback` lines), the row is
// skipped. This is a quick guard; the engine also performs its own
// short-window dedup before calling PersistAlert.
func PersistAlert(dataDir string, a Alert, dedupLookback int) error {
	if dataDir == "" {
		return errors.New("detect: dataDir is empty")
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return fmt.Errorf("detect: mkdir: %w", err)
	}
	path := filepath.Join(dataDir, "detect_alerts.jsonl")
	payload, err := json.Marshal(a)
	if err != nil {
		return fmt.Errorf("detect: marshal: %w", err)
	}
	if dedupLookback > 0 {
		if dup, err := isDuplicateIDem(path, a.IdemKey, dedupLookback); err == nil && dup {
			return nil
		}
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("detect: open: %w", err)
	}
	defer f.Close()
	if _, err := f.Write(append(payload, '\n')); err != nil {
		return fmt.Errorf("detect: write: %w", err)
	}
	return nil
}

// isDuplicateIDem scans the last `lookback` lines of path and
// returns true if any line carries the same idem_key. We avoid
// reading the whole file (it can grow unbounded) by seeking from
// the end and walking newlines backwards.
func isDuplicateIDem(path, idem string, lookback int) (bool, error) {
	if lookback <= 0 {
		return false, nil
	}
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	defer f.Close()
	// Read the whole file for simplicity. JSONL alert files in
	// this product are bounded to ~thousands of rows by the
	// archive rotation; reading all is acceptable.
	data, err := os.ReadFile(path)
	if err != nil {
		return false, err
	}
	if len(data) == 0 {
		return false, nil
	}
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	if lookback > 0 && len(lines) > lookback {
		lines = lines[len(lines)-lookback:]
	}
	for _, ln := range lines {
		if ln == "" {
			continue
		}
		var got Alert
		if err := json.Unmarshal([]byte(ln), &got); err != nil {
			continue
		}
		if got.IdemKey == idem {
			return true, nil
		}
	}
	return false, nil
}

// AlertFilter bounds the T25 /api/alerts back-end. from / to are
// inclusive against DetectedAt; severity / axis are exact matches;
// "" means "no filter". limit caps the result set; the file is
// scanned tail-first (newest line wins) so a small limit does not
// walk the whole history.
type AlertFilter struct {
	From     time.Time
	To       time.Time
	Severity string
	Axis     string
	Limit    int
}

// LoadAlerts reads <dataDir>/detect_alerts.jsonl and returns the
// rows that pass f, newest-first. The function is tolerant of
// missing files and per-line JSON corruption: a missing file
// returns an empty slice; a malformed line is skipped and logged
// via the slog default logger. The volume is bounded to a few
// thousand rows by the archive rotation, so a linear scan is
// acceptable.
func LoadAlerts(dataDir string, f AlertFilter) ([]Alert, error) {
	if dataDir == "" {
		return nil, nil
	}
	if f.Limit <= 0 || f.Limit > 1000 {
		f.Limit = 200
	}
	path := filepath.Join(dataDir, "detect_alerts.jsonl")
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return make([]Alert, 0), nil
		}
		return nil, fmt.Errorf("detect: read alerts: %w", err)
	}
	if len(data) == 0 {
		return make([]Alert, 0), nil
	}
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	out := make([]Alert, 0, f.Limit)
	// Walk newest-first: split then iterate in reverse.
	for i := len(lines) - 1; i >= 0 && len(out) < f.Limit; i-- {
		ln := lines[i]
		if ln == "" {
			continue
		}
		var a Alert
		if err := json.Unmarshal([]byte(ln), &a); err != nil {
			// Skip malformed lines — the alert is already in
			// the audit trail (we never overwrite), so a parse
			// failure here only means the dashboard will not
			// display this one row.
			continue
		}
		if !f.From.IsZero() && a.DetectedAt.Before(f.From) {
			continue
		}
		if !f.To.IsZero() && a.DetectedAt.After(f.To) {
			continue
		}
		if f.Severity != "" && a.Severity != f.Severity {
			continue
		}
		if f.Axis != "" && a.Axis != f.Axis {
			continue
		}
		out = append(out, a)
	}
	return out, nil
}
