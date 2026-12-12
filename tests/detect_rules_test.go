// tests/detect_rules_test.go: end-to-end test of the 3-axis detection
// rules + the detect engine. The 6 scenarios below map 1:1 to the
// task spec:
//
//   1. Interface jitter (3 consecutive samples > 1500ms latency).
//   2. Channel offline (2 consecutive status=offline samples).
//   3. Rate drop 30% (z-score ≥ 3 against a learned baseline).
//   4. Edge case z=2.9 → no alert (below threshold).
//   5. Edge case z=3.0 → fires exactly once (at threshold).
//   6. Recovery: a previously-firing alert clears when the window
//      no longer contains a firing sample.
//
// The test uses the in-memory `detect` engine against a freshly
// opened SQLite store so we exercise the full path the production
// service will use (store.Recent → evaluators → engine.Tick).
package tests

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"his-ops-observatory/internal/detect"
	"his-ops-observatory/internal/learn"
	"his-ops-observatory/internal/store"
)

// recordingSink captures every alert delivered to it. It is the
// canonical way for tests to assert what the engine broadcasted.
type recordingSink struct {
	mu     sync.Mutex
	alerts []detect.Alert
}

func (r *recordingSink) OnAlert(a detect.Alert) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.alerts = append(r.alerts, a)
}

func (r *recordingSink) All() []detect.Alert {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]detect.Alert, len(r.alerts))
	copy(out, r.alerts)
	return out
}

// openTestStore creates a temp-dir SQLite store and registers a
// cleanup hook. Each test gets its own DB to keep them isolated.
func openTestStore(t *testing.T) *store.Store {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "hisops.db")
	st, err := store.Open(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

// anchorTime is the wall-clock anchor used by every test. Picking
// a fixed instant makes the window math deterministic across runs.
var anchorTime = time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)

func cfg() detect.RuleConfig {
	c := detect.DefaultRuleConfig()
	c.Now = anchorTime
	return c
}

// Scenario 1: interface jitter. Three consecutive SNMP samples
// with latency > 1500ms must fire ONE warn alert; status=down must
// fire a crit on the FIRST sample.
func TestDetect_InterfaceJitter(t *testing.T) {
	st := openTestStore(t)
	nowMs := anchorTime.UnixMilli()
	evs := []store.Event{
		{Source: "snmp", DeviceID: "printer-01", TsMs: nowMs - 4*60*1000, Seq: 1, Raw: `{"latency_ms":1800,"status":"ok"}`},
		{Source: "snmp", DeviceID: "printer-01", TsMs: nowMs - 3*60*1000, Seq: 2, Raw: `{"latency_ms":1900,"status":"ok"}`},
		{Source: "snmp", DeviceID: "printer-01", TsMs: nowMs - 2*60*1000, Seq: 3, Raw: `{"latency_ms":2100,"status":"ok"}`},
	}
	for _, e := range evs {
		if _, err := st.Insert(context.Background(), e); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	alerts := detect.EvaluateInterface([]store.Event{evs[0], evs[1], evs[2]}, cfg())
	if len(alerts) != 1 {
		t.Fatalf("expected 1 alert, got %d: %+v", len(alerts), alerts)
	}
	a := alerts[0]
	if a.Axis != detect.AxisInterface || a.Subject != "printer-01" {
		t.Errorf("axis/subject mismatch: %s/%s", a.Axis, a.Subject)
	}
	if a.Severity != "warn" {
		t.Errorf("severity: want warn, got %s", a.Severity)
	}
	if !strings.Contains(a.Message, "连续 3") {
		t.Errorf("message: %q", a.Message)
	}
}

// Scenario 1b: status=down fires a crit on the very first sample.
func TestDetect_InterfaceStatusDown(t *testing.T) {
	nowMs := anchorTime.UnixMilli()
	evs := []store.Event{
		{Source: "syslog", DeviceID: "his-core", TsMs: nowMs - 1000, Raw: `status=down latency_ms=0`},
	}
	alerts := detect.EvaluateInterface(evs, cfg())
	if len(alerts) != 1 {
		t.Fatalf("expected 1 alert, got %d: %+v", len(alerts), alerts)
	}
	if alerts[0].Severity != "crit" {
		t.Errorf("severity: want crit, got %s", alerts[0].Severity)
	}
	if alerts[0].Metric != "status" {
		t.Errorf("metric: want status, got %s", alerts[0].Metric)
	}
}

// Scenario 2: channel offline. Two consecutive offline samples
// must fire a warn alert.
func TestDetect_ChannelOffline(t *testing.T) {
	nowMs := anchorTime.UnixMilli()
	evs := []store.Event{
		{Source: "syslog", DeviceID: "kiosk-04", TsMs: nowMs - 60*1000, Raw: `status=offline`},
		{Source: "syslog", DeviceID: "kiosk-04", TsMs: nowMs - 30*1000, Raw: `status=offline`},
	}
	alerts := detect.EvaluateChannel(evs, cfg())
	if len(alerts) != 1 {
		t.Fatalf("expected 1 alert, got %d: %+v", len(alerts), alerts)
	}
	a := alerts[0]
	if a.Axis != detect.AxisChannel || a.Subject != "kiosk-04" {
		t.Errorf("axis/subject mismatch: %s/%s", a.Axis, a.Subject)
	}
	if a.Severity != "warn" {
		t.Errorf("severity: want warn, got %s", a.Severity)
	}
}

// Scenario 2b: a single offline sample does NOT fire (need 2).
func TestDetect_ChannelOfflineSingleNoFire(t *testing.T) {
	nowMs := anchorTime.UnixMilli()
	evs := []store.Event{
		{Source: "syslog", DeviceID: "kiosk-05", TsMs: nowMs - 30*1000, Raw: `status=offline`},
	}
	alerts := detect.EvaluateChannel(evs, cfg())
	if len(alerts) != 0 {
		t.Fatalf("expected 0 alerts, got %d", len(alerts))
	}
}

// Scenario 3: rate drop 30%. Build a per-biz baseline with
// median=1000, stddev=200, then drop the latest 5-min bucket to 400
// (z = (400-1000)/200 = -3.0) → must fire a warn.
//
// The "current bucket" representative event is planted 30s BEFORE
// the 5-min boundary so it lands strictly inside the rule's window
// [endMs-bucketMs, endMs). Planting it AT the boundary would put
// the event in the *next* in-progress bucket and the rule would
// see "5 minutes of zero events" — wrong direction, wrong message.
func TestDetect_RateDrop30Percent(t *testing.T) {
	nowMs := anchorTime.UnixMilli()
	bucketMs := int64(300 * 1000)
	bucketStart := (nowMs / bucketMs) * bucketMs
	// The rule compares the most recent complete 5-min bucket
	// [bucketStart-bucketMs, bucketStart) against the baseline.
	// Plant the "current bucket" representative 30s before the
	// boundary so it lands strictly inside that window.
	evs := []store.Event{
		{Source: "his-sql", BizType: "register", Count: 400, TsMs: bucketStart - 30*1000, Seq: 1},
	}
	// Pre-built baseline: median=1000, stddev=200. The 3 prior
	// buckets in production would be the source of this; here we
	// inject the baseline directly so the test focuses on the
	// drop detection itself.
	baselines := map[string]learn.Baseline{
		"register": {
			BizType: "register", Median: 1000, MAD: 200.0 / 1.4826, StdDev: 200.0,
			BucketSec: 300, Fallback: false, SampleCount: 3,
		},
	}
	alerts := detect.EvaluateRate(evs, baselines, 300, cfg())
	if len(alerts) != 1 {
		t.Fatalf("expected 1 rate alert, got %d: %+v", len(alerts), alerts)
	}
	a := alerts[0]
	if a.Axis != detect.AxisRate {
		t.Errorf("axis: want rate, got %s", a.Axis)
	}
	if a.Severity != "warn" {
		t.Errorf("severity: want warn, got %s", a.Severity)
	}
	if !strings.Contains(a.Message, "register") {
		t.Errorf("message: %q", a.Message)
	}
}

// Scenario 4: z=2.9 (below threshold) → no alert. The "current
// bucket" event is planted inside the [endMs-bucketMs, endMs)
// window so the rule actually sees count=420 and computes z=-2.9,
// rather than treating it as "5 minutes of zero events" (which
// would be a different, louder message).
func TestDetect_RateEdgeZ29(t *testing.T) {
	nowMs := anchorTime.UnixMilli()
	bucketMs := int64(300 * 1000)
	bucketStart := (nowMs / bucketMs) * bucketMs
	// median=1000, stddev=200 → z=2.9 when current=420.
	evs := []store.Event{
		{Source: "his-sql", BizType: "pay", Count: 420, TsMs: bucketStart - 30*1000, Seq: 1},
	}
	baselines := map[string]learn.Baseline{
		"pay": {BizType: "pay", Median: 1000, StdDev: 200, BucketSec: 300, SampleCount: 3},
	}
	alerts := detect.EvaluateRate(evs, baselines, 300, cfg())
	if len(alerts) != 0 {
		t.Fatalf("expected 0 alerts at z=2.9, got %d: %+v", len(alerts), alerts)
	}
}

// Scenario 5: z=3.0 (exactly at threshold) → fires exactly once.
// Same "plant inside the window" convention as Scenario 4 so the
// rule computes z=-3.0 (not "zero events" with a different
// IdemKey, which would still pass the count check but not the
// idem_key stability check below).
func TestDetect_RateEdgeZ30(t *testing.T) {
	nowMs := anchorTime.UnixMilli()
	bucketMs := int64(300 * 1000)
	bucketStart := (nowMs / bucketMs) * bucketMs
	// median=1000, stddev=200 → z=3.0 when current=400.
	evs := []store.Event{
		{Source: "his-sql", BizType: "pay", Count: 400, TsMs: bucketStart - 30*1000, Seq: 1},
	}
	baselines := map[string]learn.Baseline{
		"pay": {BizType: "pay", Median: 1000, StdDev: 200, BucketSec: 300, SampleCount: 3},
	}
	alerts := detect.EvaluateRate(evs, baselines, 300, cfg())
	if len(alerts) != 1 {
		t.Fatalf("expected 1 alert at z=3.0, got %d: %+v", len(alerts), alerts)
	}
	// Idempotency: a second scan with the same events must produce
	// the same idem_key so downstream dedup is well-defined.
	alerts2 := detect.EvaluateRate(evs, baselines, 300, cfg())
	if len(alerts2) != 1 || alerts2[0].IdemKey != alerts[0].IdemKey {
		t.Fatalf("idem_key must be stable: %q vs %q", alerts[0].IdemKey, alerts2[0].IdemKey)
	}
	_ = math.Abs(0) // keep import list stable on conditional builds
}

// Scenario 6: recovery. Plant an interface alert, then a follow-up
// scan with NO bad samples in the window must emit a recovery alert
// with severity="info" and a "RECOVERED" message prefix.
func TestDetect_Recovery(t *testing.T) {
	nowMs := anchorTime.UnixMilli()
	// Prior scan's alert.
	prior := []detect.Alert{
		{Axis: detect.AxisChannel, Subject: "kiosk-07", Severity: "warn",
			Message: "通道 kiosk-07 连续 2 次离线", Metric: "status",
			WindowMs: 5 * 60 * 1000, DetectedAt: anchorTime.Add(-time.Minute),
			IdemKey: "channel|kiosk-07|" + formatBucketKeyTs(nowMs-2*60*1000)},
	}
	// Current window contains only ONLINE samples.
	evs := []store.Event{
		{Source: "syslog", DeviceID: "kiosk-07", TsMs: nowMs - 30*1000, Raw: `status=online`},
		{Source: "syslog", DeviceID: "kiosk-07", TsMs: nowMs - 10*1000, Raw: `status=online`},
	}
	out := detect.EvaluateRecovery(evs, prior, cfg())
	if len(out) != 1 {
		t.Fatalf("expected 1 recovery alert, got %d: %+v", len(out), out)
	}
	r := out[0]
	if r.Severity != "info" {
		t.Errorf("severity: want info, got %s", r.Severity)
	}
	if !strings.HasPrefix(r.Message, "RECOVERED") {
		t.Errorf("message: %q (want RECOVERED prefix)", r.Message)
	}
	if r.Axis != detect.AxisChannel || r.Subject != "kiosk-07" {
		t.Errorf("axis/subject: %s/%s", r.Axis, r.Subject)
	}
}

// Engine integration: run a full Tick() over a freshly populated
// store, verify alerts are broadcast to a sink and the JSONL file
// is written.
func TestDetect_EngineTickWritesAndBroadcasts(t *testing.T) {
	dir := t.TempDir()
	st := openTestStore(t)
	nowMs := anchorTime.UnixMilli()
	// Plant 3 high-latency samples.
	for i := 0; i < 3; i++ {
		_, err := st.Insert(context.Background(), store.Event{
			Source: "snmp", DeviceID: "printer-09",
			TsMs: nowMs - int64(4-i)*60*1000, Seq: int64(i + 1),
			Raw: `{"latency_ms":2200,"status":"ok"}`,
		})
		if err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	sink := &recordingSink{}
	eng := detect.NewEngine(st, detect.EngineConfig{
		DataDir:  dir,
		Interval: 30 * time.Second,
		Rules:    cfg(),
	})
	eng.AttachSink(sink)
	if err := eng.Tick(context.Background()); err != nil {
		t.Fatalf("engine.Tick: %v", err)
	}
	all := sink.All()
	if len(all) == 0 {
		t.Fatal("sink received no alerts")
	}
	// At least one alert must be the interface warn.
	var found bool
	for _, a := range all {
		if a.Axis == detect.AxisInterface && a.Subject == "printer-09" && a.Severity == "warn" {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("did not see expected interface alert in sink: %+v", all)
	}
	// JSONL file must exist and contain at least one row.
	alertsPath := filepath.Join(dir, "detect_alerts.jsonl")
	if _, err := os.Stat(alertsPath); err != nil {
		t.Fatalf("detect_alerts.jsonl missing: %v", err)
	}
	raw, err := os.ReadFile(alertsPath)
	if err != nil {
		t.Fatalf("read alerts jsonl: %v", err)
	}
	lines := strings.Split(strings.TrimRight(string(raw), "\n"), "\n")
	if len(lines) < 1 {
		t.Fatalf("expected at least 1 line, got 0")
	}
	var got detect.Alert
	if err := json.Unmarshal([]byte(lines[0]), &got); err != nil {
		t.Fatalf("unmarshal alert: %v", err)
	}
	if got.Axis == "" || got.Subject == "" {
		t.Errorf("alert missing axis/subject: %+v", got)
	}
}

// Engine dedup: a second Tick on the same store must not re-page
// for the same firing because the idem_key dedup file is consulted.
func TestDetect_EngineIdempotent(t *testing.T) {
	dir := t.TempDir()
	st := openTestStore(t)
	nowMs := anchorTime.UnixMilli()
	for i := 0; i < 3; i++ {
		_, err := st.Insert(context.Background(), store.Event{
			Source: "snmp", DeviceID: "printer-10",
			TsMs: nowMs - int64(4-i)*60*1000, Seq: int64(i + 1),
			Raw: `{"latency_ms":2300,"status":"ok"}`,
		})
		if err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	eng := detect.NewEngine(st, detect.EngineConfig{DataDir: dir, Interval: 30 * time.Second, Rules: cfg()})
	if err := eng.Tick(context.Background()); err != nil {
		t.Fatalf("tick1: %v", err)
	}
	// Snapshot file size, tick again, expect same size (no new row).
	alertsPath := filepath.Join(dir, "detect_alerts.jsonl")
	first, err := os.ReadFile(alertsPath)
	if err != nil {
		t.Fatalf("read after tick1: %v", err)
	}
	firstLines := countLines(string(first))
	if err := eng.Tick(context.Background()); err != nil {
		t.Fatalf("tick2: %v", err)
	}
	second, err := os.ReadFile(alertsPath)
	if err != nil {
		t.Fatalf("read after tick2: %v", err)
	}
	secondLines := countLines(string(second))
	if firstLines != secondLines {
		t.Errorf("expected dedup-stable file size: tick1=%d lines, tick2=%d lines", firstLines, secondLines)
	}
}

func countLines(s string) int {
	if s == "" {
		return 0
	}
	return strings.Count(s, "\n")
}

// formatBucketKeyTs mirrors detect.bucketKey's 1-minute bucketing.
// We re-implement it here instead of exporting the production
// helper because the helper is intentionally unexported.
func formatBucketKeyTs(tsMs int64) string {
	res := int64(60000)
	b := (tsMs / res) * res
	// string builder is overkill for one int.
	return int64ToA(b)
}

func int64ToA(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
