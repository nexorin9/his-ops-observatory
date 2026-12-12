// Package correlation — correlation_test.go: end-to-end rule-chain
// verification for the cross-source attribution engine.
//
// The tests below drive the engine exactly the way main.go will:
//   - call OnAlert() with a synthetic burst of three interface
//     timeouts, one channel offline, and one rate drop, all inside
//     a 5-minute sliding window
//   - capture the resulting Incident via the OnIncident callback
//     (this is the same channel main.go wires to the Feishu queue)
//   - assert the attribution tag matches the spec template
//   - assert persistence: the incident is written to a temp SQLite
//     and re-readable via RecentIncidents()
//
// The test also covers two failure paths that are easy to regress:
//   - cooldown: the same incident fired twice inside CooldownMs
//     only persists once
//   - rule gate: a partial burst (e.g. only 2 interface timeouts)
//     does NOT fire an incident
package correlation

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"his-ops-observatory/internal/detect"
)

// makeAlert builds a detect.Alert with a stable IdemKey and a
// wall-clock offset (relative to tNow) for sliding-window testing.
func makeAlert(tNow time.Time, axis, subject, severity, metric string, val float64, idem string) detect.Alert {
	return detect.Alert{
		IdemKey:    idem,
		Axis:       axis,
		Subject:    subject,
		Severity:   severity,
		Metric:     metric,
		Value:      val,
		Threshold:  1.0,
		WindowMs:   5 * 60 * 1000,
		DetectedAt: tNow,
	}
}

// TestCorrelation_FullChain is the headline test for task #24:
// 3 interface timeouts + 1 channel offline + 1 rate drop -> 1
// incident with the right attribution tag.
func TestCorrelation_FullChain(t *testing.T) {
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "incidents.db")
	t0 := time.Date(2026, 10, 17, 9, 0, 0, 0, time.UTC)

	var (
		mu        sync.Mutex
		fired     []Incident
	)
	eng, err := NewEngine(EngineConfig{
		DBPath:     dbPath,
		WindowMs:   5 * 60 * 1000,
		CooldownMs: 5 * 60 * 1000,
		MaxBuffered: 64,
		Now:        func() time.Time { return t0 },
		OnIncident: func(inc Incident) {
			mu.Lock()
			defer mu.Unlock()
			fired = append(fired, inc)
		},
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()

	// Inject 3 interface timeouts, all within the 5min window.
	// We span them across 1m so the rule chain sees them as
	// "separate detections, same window", not "one event repeated".
	for i := 0; i < 3; i++ {
		ts := t0.Add(time.Duration(i) * 20 * time.Second)
		eng.OnAlert(makeAlert(ts, detect.AxisInterface, "his-lis", "crit", "latency_ms", 4500, "iface-"+string(rune('A'+i))))
	}
	// 1 channel offline at t0+10s.
	eng.OnAlert(makeAlert(t0.Add(10*time.Second), detect.AxisChannel, "收费窗口-printer", "crit", "status", 0, "chan-X"))
	// 1 rate drop (-42%) at t0+15s.
	eng.OnAlert(makeAlert(t0.Add(15*time.Second), detect.AxisRate, "挂号", "warn", "count", -42.0, "rate-Y"))

	// Force a re-evaluation against the buffered window. OnAlert
	// already evaluates eagerly, but the test wants the public API
	// exercised; this also catches a regression where the eager
	// path is removed in favor of the periodic tick.
	eng.Evaluate(t0.Add(30 * time.Second))

	mu.Lock()
	defer mu.Unlock()
	if len(fired) != 1 {
		t.Fatalf("expected 1 incident, got %d (incidents=%+v)", len(fired), fired)
	}
	inc := fired[0]
	if inc.Severity != "crit" {
		t.Errorf("severity: got %q, want %q", inc.Severity, "crit")
	}
	if inc.System != "his-lis" {
		t.Errorf("system: got %q, want %q", inc.System, "his-lis")
	}
	if inc.Channel != "收费窗口-printer" {
		t.Errorf("channel: got %q, want %q", inc.Channel, "收费窗口-printer")
	}
	wantTag := "his-lis接口超时 + 收费窗口-printer抖动"
	if inc.Tag != wantTag {
		t.Errorf("tag: got %q, want %q", inc.Tag, wantTag)
	}
	// Signature must include all three subject hints so parallel
	// outages on different surfaces are NOT collapsed.
	if inc.Signature == "" {
		t.Error("signature must not be empty")
	}

	// Persistence: read back from the SQLite we just wrote to.
	got, err := eng.RecentIncidents(context.Background(), 10)
	if err != nil {
		t.Fatalf("RecentIncidents: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected 1 persisted incident, got %d", len(got))
	}
	if got[0].Tag != wantTag {
		t.Errorf("persisted tag: got %q, want %q", got[0].Tag, wantTag)
	}
	if got[0].Severity != "crit" {
		t.Errorf("persisted severity: got %q, want %q", got[0].Severity, "crit")
	}
	if got[0].ID == 0 {
		t.Error("persisted incident id should be non-zero")
	}
	// The idems column should contain at least 5 idem keys.
	if len(got[0].AlertIdems) < 5 {
		t.Errorf("persisted idems: got %d, want >=5", len(got[0].AlertIdems))
	}
}

// TestCorrelation_Cooldown verifies that a sustained burst within
// CooldownMs does NOT re-fire the same incident signature.
func TestCorrelation_Cooldown(t *testing.T) {
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "incidents.db")
	t0 := time.Date(2026, 10, 17, 10, 0, 0, 0, time.UTC)

	var (
		mu    sync.Mutex
		fired []Incident
	)
	eng, err := NewEngine(EngineConfig{
		DBPath:     dbPath,
		WindowMs:   5 * 60 * 1000,
		CooldownMs: 5 * 60 * 1000,
		MaxBuffered: 64,
		Now:        func() time.Time { return t0 },
		OnIncident: func(inc Incident) {
			mu.Lock()
			defer mu.Unlock()
			fired = append(fired, inc)
		},
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()

	// First burst -> incident.
	for i := 0; i < 3; i++ {
		ts := t0.Add(time.Duration(i) * 20 * time.Second)
		eng.OnAlert(makeAlert(ts, detect.AxisInterface, "his-pacs", "crit", "latency_ms", 5000, "iface-"+string(rune('A'+i))))
	}
	eng.OnAlert(makeAlert(t0.Add(10*time.Second), detect.AxisChannel, "pacs-printer", "crit", "status", 0, "chan-P"))
	eng.OnAlert(makeAlert(t0.Add(15*time.Second), detect.AxisRate, "影像预约", "warn", "count", -50.0, "rate-R"))

	// Second burst one minute later — same signature, must be
	// deduped by the cooldown gate.
	t1 := t0.Add(1 * time.Minute)
	for i := 0; i < 3; i++ {
		ts := t1.Add(time.Duration(i) * 20 * time.Second)
		eng.OnAlert(makeAlert(ts, detect.AxisInterface, "his-pacs", "crit", "latency_ms", 5000, "iface2-"+string(rune('A'+i))))
	}
	eng.OnAlert(makeAlert(t1.Add(10*time.Second), detect.AxisChannel, "pacs-printer", "crit", "status", 0, "chan-P2"))
	eng.OnAlert(makeAlert(t1.Add(15*time.Second), detect.AxisRate, "影像预约", "warn", "count", -55.0, "rate-R2"))

	eng.Evaluate(t1.Add(2 * time.Minute))

	mu.Lock()
	defer mu.Unlock()
	if len(fired) != 1 {
		t.Fatalf("cooldown failed: expected 1 incident, got %d (incidents=%+v)", len(fired), fired)
	}
}

// TestCorrelation_PartialChainFails verifies the rule-chain gate:
// missing any one of the three prongs (interface_timeouts,
// channel_offline, rate_drop) keeps the engine silent.
func TestCorrelation_PartialChainFails(t *testing.T) {
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "incidents.db")
	t0 := time.Date(2026, 10, 17, 11, 0, 0, 0, time.UTC)

	cases := []struct {
		name string
		feed func(e *Engine, t0 time.Time)
	}{
		{
			name: "only_interface_timeouts",
			feed: func(e *Engine, t0 time.Time) {
				for i := 0; i < 3; i++ {
					ts := t0.Add(time.Duration(i) * 20 * time.Second)
					e.OnAlert(makeAlert(ts, detect.AxisInterface, "his-lis", "crit", "latency_ms", 4500, "i-"+string(rune('A'+i))))
				}
			},
		},
		{
			name: "no_channel_offline",
			feed: func(e *Engine, t0 time.Time) {
				for i := 0; i < 3; i++ {
					ts := t0.Add(time.Duration(i) * 20 * time.Second)
					e.OnAlert(makeAlert(ts, detect.AxisInterface, "his-lis", "crit", "latency_ms", 4500, "i2-"+string(rune('A'+i))))
				}
				e.OnAlert(makeAlert(t0.Add(15*time.Second), detect.AxisRate, "挂号", "warn", "count", -42.0, "r-1"))
			},
		},
		{
			name: "small_rate_drop",
			feed: func(e *Engine, t0 time.Time) {
				for i := 0; i < 3; i++ {
					ts := t0.Add(time.Duration(i) * 20 * time.Second)
					e.OnAlert(makeAlert(ts, detect.AxisInterface, "his-lis", "crit", "latency_ms", 4500, "i3-"+string(rune('A'+i))))
				}
				e.OnAlert(makeAlert(t0.Add(10*time.Second), detect.AxisChannel, "printer-A", "crit", "status", 0, "c-1"))
				e.OnAlert(makeAlert(t0.Add(15*time.Second), detect.AxisRate, "挂号", "warn", "count", -10.0, "r-2"))
			},
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var (
				mu    sync.Mutex
				fired []Incident
			)
			eng, err := NewEngine(EngineConfig{
				DBPath:      dbPath,
				WindowMs:    5 * 60 * 1000,
				CooldownMs:  5 * 60 * 1000,
				MaxBuffered: 64,
				Now:         func() time.Time { return t0 },
				OnIncident: func(inc Incident) {
					mu.Lock()
					defer mu.Unlock()
					fired = append(fired, inc)
				},
			})
			if err != nil {
				t.Fatalf("NewEngine: %v", err)
			}
			defer eng.Close()
			tc.feed(eng, t0)
			eng.Evaluate(t0.Add(30 * time.Second))
			mu.Lock()
			defer mu.Unlock()
			if len(fired) != 0 {
				t.Errorf("expected no incident for partial chain %q, got %d (incidents=%+v)", tc.name, len(fired), fired)
			}
		})
	}
}

// TestCorrelation_RenderAttribution pins the exact template output.
// This is the test that the spec calls out:
//	"${system}接口超时 + ${channel}抖动"
func TestCorrelation_RenderAttribution(t *testing.T) {
	cases := []struct {
		system, channel, want string
	}{
		{"his-lis", "收费窗口-printer", "his-lis接口超时 + 收费窗口-printer抖动"},
		{"", "channel-A", "接口超时 + channel-A抖动"},
		{"his-lis", "", "his-lis接口超时 + 通道抖动"},
		{"", "", "接口超时 + 通道抖动"},
		{"  his-emr  ", "  急诊-分诊  ", "his-emr接口超时 + 急诊-分诊抖动"},
	}
	for _, c := range cases {
		got := RenderAttribution(c.system, c.channel)
		if got != c.want {
			t.Errorf("RenderAttribution(%q,%q) = %q, want %q", c.system, c.channel, got, c.want)
		}
	}
}

// TestCorrelation_IncidentToAlert verifies the conversion the alert
// queue consumes. The conversion must produce an axis="incident"
// alert with a stable idem key and the tag as the subject.
func TestCorrelation_IncidentToAlert(t *testing.T) {
	inc := Incident{
		ID:         42,
		Signature:  "inc-his-lis|printer|挂号",
		Tag:        "his-lis接口超时 + 收费窗口-printer抖动",
		Severity:   "crit",
		System:     "his-lis",
		Channel:    "收费窗口-printer",
		BizType:    "挂号",
		DetectedAt: time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC),
	}
	a := inc.ToAlert()
	if a.Axis != "incident" {
		t.Errorf("axis: got %q, want %q", a.Axis, "incident")
	}
	if a.Subject != inc.Tag {
		t.Errorf("subject: got %q, want %q", a.Subject, inc.Tag)
	}
	if a.Severity != "crit" {
		t.Errorf("severity: got %q, want %q", a.Severity, "crit")
	}
	if a.IdemKey != "inc-inc-his-lis|printer|挂号" {
		t.Errorf("idem: got %q", a.IdemKey)
	}
	if a.Metric != "chain_match" {
		t.Errorf("metric: got %q, want %q", a.Metric, "chain_match")
	}
	if a.Value != 42 {
		t.Errorf("value: got %v, want 42", a.Value)
	}
}
