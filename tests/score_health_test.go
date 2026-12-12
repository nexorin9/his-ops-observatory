// Package tests — score_health_test.go: unit coverage for the
// three-axis health score in internal/score.
//
// The tests are pure data-driven: every assertion feeds a synthetic
// Inputs struct into score.Compute and reads back the resulting
// Health. This pattern is intentional — score.Compute must stay
// I/O-free so the rest of the system can use it as a building
// block. The HTTP handler is a thin wrapper that calls
// score.CollectInputs, which IS allowed to touch the store.
package tests

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"his-ops-observatory/internal/score"
	"his-ops-observatory/internal/store"
	"his-ops-observatory/internal/ticket"
)

const scoreTestNowMs int64 = 1_700_000_000_000

// mkEvent builds a store.Event with the given source/biz/device/timestamp.
// The remaining fields are zero, which is fine for the score logic
// (the function only reads Source, BizType, DeviceID, TsMs).
func mkEvent(source, biz, device string, tsMs int64) store.Event {
	return store.Event{
		Source:   source,
		BizType:  biz,
		DeviceID: device,
		TsMs:     tsMs,
	}
}

func TestScoreCompute_AllEmpty_ReturnsFloor(t *testing.T) {
	// No data at all → every sub-score falls back to the Floor.
	h := score.Compute(score.Inputs{
		NowMs: scoreTestNowMs,
	})
	if h.OverallScore < score.Floor-0.01 {
		t.Fatalf("overall < floor: %.2f", h.OverallScore)
	}
	if h.SubScores.Interface != score.Floor {
		t.Fatalf("interface want %.1f got %.1f", score.Floor, h.SubScores.Interface)
	}
	if h.SubScores.Channel != score.Floor {
		t.Fatalf("channel want %.1f got %.1f", score.Floor, h.SubScores.Channel)
	}
	if h.SubScores.Ticket != score.Floor {
		t.Fatalf("ticket want %.1f got %.1f", score.Floor, h.SubScores.Ticket)
	}
	if h.Details.TotalTickets != 0 || h.Details.OpenTickets != 0 {
		t.Fatalf("ticket counts not zero: %+v", h.Details)
	}
}

func TestScoreCompute_AllSourcesLive_AllDevicesLive_NoTickets_Perfect(t *testing.T) {
	// 3 sources, all live in window; 4 devices, all live in window;
	// no tickets → interface 100, channel 100, ticket 20, weighted
	// accordingly.
	win := scoreTestNowMs - int64((5*time.Minute).Milliseconds())
	evs := []store.Event{
		mkEvent("his-sql", "register", "", win+1_000),
		mkEvent("his-sql", "pay", "", win+2_000),
		mkEvent("syslog", "register", "printer-01", win+3_000),
		mkEvent("syslog", "register", "kiosk-04", win+4_000),
		mkEvent("snmp", "heartbeat", "printer-01", win+5_000),
	}
	h := score.Compute(score.Inputs{
		WindowEvents:  evs,
		WindowStartMs: win,
		NowMs:         scoreTestNowMs,
	})
	if h.SubScores.Interface < 99.9 {
		t.Fatalf("interface not 100: %.2f", h.SubScores.Interface)
	}
	if h.SubScores.Channel < 99.9 {
		t.Fatalf("channel not 100: %.2f", h.SubScores.Channel)
	}
	// ticket=20 (floor) because no tickets were provided
	want := 0.4*100 + 0.3*100 + 0.3*score.Floor
	if math.Abs(h.OverallScore-want) > 0.2 {
		t.Fatalf("overall want %.2f got %.2f", want, h.OverallScore)
	}
}

func TestScoreCompute_StaleInterface_HalfLive_ChannelAllLive(t *testing.T) {
	// 4 distinct (source, biz_type) pairs, 2 fresh → interface 50;
	// 2 distinct device_ids, both live → channel 100.
	win := scoreTestNowMs - int64((5*time.Minute).Milliseconds())
	old := win - int64((10*time.Minute).Milliseconds()) // 10m old
	evs := []store.Event{
		mkEvent("his-sql", "register", "d1", win+1_000), // live
		mkEvent("his-sql", "pay", "d2", win+2_000),      // live
		mkEvent("syslog", "register", "d1", old),        // stale
		mkEvent("syslog", "dispense", "d2", old),        // stale
	}
	h := score.Compute(score.Inputs{
		WindowEvents:  evs,
		WindowStartMs: win,
		NowMs:         scoreTestNowMs,
	})
	if math.Abs(h.SubScores.Interface-50.0) > 0.2 {
		t.Fatalf("interface want 50 got %.2f", h.SubScores.Interface)
	}
	if h.SubScores.Channel < 99.9 {
		t.Fatalf("channel want 100 got %.2f", h.SubScores.Channel)
	}
	// interface=50, channel=100, ticket=20 → 0.4*50 + 0.3*100 + 0.3*20
	want := 0.4*50 + 0.3*100 + 0.3*score.Floor
	if math.Abs(h.OverallScore-want) > 0.2 {
		t.Fatalf("overall want %.2f got %.2f", want, h.OverallScore)
	}
}

func TestScoreCompute_StaleChannel_HalfLive_InterfaceAllLive(t *testing.T) {
	// 2 sources both live, 4 devices only 1 live.
	win := scoreTestNowMs - int64((5*time.Minute).Milliseconds())
	old := win - int64((10*time.Minute).Milliseconds())
	evs := []store.Event{
		mkEvent("his-sql", "register", "", win+1_000),
		mkEvent("his-sql", "pay", "", win+2_000),
		mkEvent("syslog", "register", "d1", win+3_000),     // live
		mkEvent("syslog", "register", "d2", old),          // stale
		mkEvent("syslog", "register", "d3", old),          // stale
		mkEvent("syslog", "register", "d4", old),          // stale
	}
	h := score.Compute(score.Inputs{
		WindowEvents:  evs,
		WindowStartMs: win,
		NowMs:         scoreTestNowMs,
	})
	if h.SubScores.Interface < 99.9 {
		t.Fatalf("interface want 100 got %.2f", h.SubScores.Interface)
	}
	// 1 of 4 devices live → 25
	if math.Abs(h.SubScores.Channel-25.0) > 0.2 {
		t.Fatalf("channel want 25 got %.2f", h.SubScores.Channel)
	}
	// 0.4*100 + 0.3*25 + 0.3*20
	want := 0.4*100 + 0.3*25 + 0.3*score.Floor
	if math.Abs(h.OverallScore-want) > 0.2 {
		t.Fatalf("overall want %.2f got %.2f", want, h.OverallScore)
	}
}

func TestScoreCompute_HeartbeatOnly_DoesNotAffectInterface(t *testing.T) {
	// Heartbeat events are explicitly excluded from the interface
	// denominator. With only heartbeats, the interface axis should
	// fall back to the Floor (no "process" sources seen).
	win := scoreTestNowMs - int64((5*time.Minute).Milliseconds())
	evs := []store.Event{
		mkEvent("syslog", "heartbeat", "d1", win+1_000),
		mkEvent("snmp", "heartbeat", "d2", win+2_000),
	}
	h := score.Compute(score.Inputs{
		WindowEvents:  evs,
		WindowStartMs: win,
		NowMs:         scoreTestNowMs,
	})
	if h.SubScores.Interface != score.Floor {
		t.Fatalf("heartbeat-only interface want floor %.1f got %.1f",
			score.Floor, h.SubScores.Interface)
	}
	// 2 devices both live → channel 100
	if h.SubScores.Channel < 99.9 {
		t.Fatalf("channel want 100 got %.2f", h.SubScores.Channel)
	}
}

func TestScoreCompute_TicketHealthy_HighScore(t *testing.T) {
	// 0 open / 10 closed → ticket 100 + 5 bonus clamped to 100
	// → ticket 100; closedShare = 1.0
	h := score.Compute(score.Inputs{
		NowMs:         scoreTestNowMs,
		OpenTickets:   0,
		ClosedTickets: 10,
	})
	if h.SubScores.Ticket < 99.9 {
		t.Fatalf("ticket want 100 got %.2f", h.SubScores.Ticket)
	}
	if h.Details.ClosedShare != 1.0 {
		t.Fatalf("closed_share want 1.0 got %.4f", h.Details.ClosedShare)
	}
}

func TestScoreCompute_TicketOverloaded_LowScore(t *testing.T) {
	// 9 open / 1 closed → ticket 10 + 0 bonus (closedShare=0.1 < 0.6)
	// → floor 20
	h := score.Compute(score.Inputs{
		NowMs:         scoreTestNowMs,
		OpenTickets:   9,
		ClosedTickets: 1,
	})
	if h.SubScores.Ticket != score.Floor {
		t.Fatalf("ticket overloaded want floor %.1f got %.1f",
			score.Floor, h.SubScores.Ticket)
	}
}

func TestScoreCompute_TicketMedium_BonusApplied(t *testing.T) {
	// 4 open / 6 closed → closedShare=0.6 → bonus applies; raw
	// (1 - 0.4) * 100 = 60, +5 = 65
	h := score.Compute(score.Inputs{
		NowMs:         scoreTestNowMs,
		OpenTickets:   4,
		ClosedTickets: 6,
	})
	if math.Abs(h.SubScores.Ticket-65.0) > 0.2 {
		t.Fatalf("ticket want 65 got %.2f", h.SubScores.Ticket)
	}
}

func TestScoreCompute_OverallWeightedCorrectly(t *testing.T) {
	// Pin interface=80, channel=70, ticket=65 → 0.4*80 + 0.3*70 + 0.3*65
	// = 32 + 21 + 19.5 = 72.5
	win := scoreTestNowMs - int64((5*time.Minute).Milliseconds())
	old := win - int64((10*time.Minute).Milliseconds())
	// 5 (source, biz_type) pairs, 4 live → 80. The his-sql events
	// share no device (empty) so the channel axis denominator is
	// controlled by the heartbeat block below.
	evs := []store.Event{
		mkEvent("his-sql", "register", "", win+1_000),
		mkEvent("his-sql", "pay", "", win+2_000),
		mkEvent("his-sql", "dispense", "", win+3_000),
		mkEvent("his-sql", "admit", "", win+4_000),
		mkEvent("his-sql", "discharge", "", old),
	}
	// channel — 10 distinct devices, 7 live → 70
	for i := 0; i < 10; i++ {
		ts := old
		if i < 7 {
			ts = win + int64(i+10)*1000
		}
		evs = append(evs, mkEvent("syslog", "heartbeat", "d-"+string(rune('a'+i)), ts))
	}
	h := score.Compute(score.Inputs{
		WindowEvents:  evs,
		WindowStartMs: win,
		NowMs:         scoreTestNowMs,
		OpenTickets:   2,
		ClosedTickets: 3, // 0.6 closed share → bonus → (1-0.4)*100 + 5 = 65
	})
	if math.Abs(h.SubScores.Interface-80.0) > 0.2 {
		t.Fatalf("interface want 80 got %.2f", h.SubScores.Interface)
	}
	if math.Abs(h.SubScores.Channel-70.0) > 0.2 {
		t.Fatalf("channel want 70 got %.2f", h.SubScores.Channel)
	}
	if math.Abs(h.SubScores.Ticket-65.0) > 0.2 {
		t.Fatalf("ticket want 65 got %.2f", h.SubScores.Ticket)
	}
	want := 0.4*80 + 0.3*70 + 0.3*65
	if math.Abs(h.OverallScore-want) > 0.2 {
		t.Fatalf("overall want %.2f got %.2f", want, h.OverallScore)
	}
}

func TestScoreCompute_ChannelSkipsEmptyDeviceID(t *testing.T) {
	// Events without a device_id should NOT inflate the channel
	// denominator.
	win := scoreTestNowMs - int64((5*time.Minute).Milliseconds())
	evs := []store.Event{
		mkEvent("his-sql", "register", "", win+1_000), // empty device_id
		mkEvent("his-sql", "pay", "", win+2_000),      // empty device_id
	}
	h := score.Compute(score.Inputs{
		WindowEvents:  evs,
		WindowStartMs: win,
		NowMs:         scoreTestNowMs,
	})
	if h.Details.ChannelDevices != 0 {
		t.Fatalf("channel devices should be 0, got %d", h.Details.ChannelDevices)
	}
}

func TestScoreCompute_SourceActivityMap_GroupsCorrectly(t *testing.T) {
	// 6 events: 3x his-sql/register, 2x his-sql/pay, 1x syslog/register/d1
	// → 3 groups, sum of counts 6.
	win := scoreTestNowMs - int64((5*time.Minute).Milliseconds())
	evs := []store.Event{
		{Source: "his-sql", BizType: "register", Count: 3, TsMs: win + 1_000},
		{Source: "his-sql", BizType: "pay", Count: 2, TsMs: win + 2_000},
		{Source: "syslog", BizType: "register", DeviceID: "d1", Count: 1, TsMs: win + 3_000},
	}
	groups := score.SourceActivityMap(score.Inputs{
		WindowEvents:  evs,
		WindowStartMs: win,
		NowMs:         scoreTestNowMs,
	})
	if len(groups) != 3 {
		t.Fatalf("want 3 groups, got %d (%+v)", len(groups), groups)
	}
	var sum int64
	for _, g := range groups {
		sum += g.Count
	}
	if sum != 6 {
		t.Fatalf("count sum want 6 got %d", sum)
	}
}

func TestScoreCompute_HealthJSONMarshals(t *testing.T) {
	// Round-trip through encoding/json to confirm the field names
	// are stable and the response is valid for the browser.
	win := scoreTestNowMs - int64((5*time.Minute).Milliseconds())
	evs := []store.Event{
		mkEvent("his-sql", "register", "", win+1_000),
		mkEvent("syslog", "heartbeat", "d1", win+2_000),
	}
	h := score.Compute(score.Inputs{
		WindowEvents:  evs,
		WindowStartMs: win,
		NowMs:         scoreTestNowMs,
		OpenTickets:   1,
		ClosedTickets: 2,
	})
	raw, err := json.Marshal(h)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for _, key := range []string{
		"overall_score", "sub_scores", "interface", "channel", "ticket",
		"details", "interface_sources", "closed_share",
		"generated_at_ms", "window_seconds",
	} {
		if !contains(string(raw), key) {
			t.Fatalf("JSON missing key %q: %s", key, raw)
		}
	}
}

func TestScoreCollectInputs_ReadsFromStore(t *testing.T) {
	// End-to-end: open a temp SQLite, write some events, then
	// confirm CollectInputs surfaces them. This is the only test
	// that touches the real store; the rest are pure data-driven.
	dir := t.TempDir()
	stPath := filepath.Join(dir, "events.db")
	ctx := context.Background()
	st, err := store.Open(ctx, stPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	now := time.Now().UnixMilli()
	// Inside the 5m window
	for i := 0; i < 3; i++ {
		_, err := st.Insert(ctx, store.Event{
			Source: "his-sql", BizType: "register",
			TsMs: now - int64(i+1)*int64(time.Second/time.Millisecond),
			Seq:  int64(i + 1),
		})
		if err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	// Outside the 5m window (10m old)
	_, _ = st.Insert(ctx, store.Event{
		Source: "his-sql", BizType: "pay",
		TsMs: now - int64(10*time.Minute/time.Millisecond),
		Seq:   99,
	})
	in, err := score.CollectInputs(ctx, st, nil)
	if err != nil {
		t.Fatalf("collect: %v", err)
	}
	if len(in.WindowEvents) < 4 {
		t.Fatalf("expected at least 4 events, got %d", len(in.WindowEvents))
	}
	if in.WindowStartMs == 0 {
		t.Fatalf("window start not set")
	}
}

func TestScoreCollectInputs_ReadsTicketStore(t *testing.T) {
	// When a ticket store is provided, CollectInputs must count
	// open and closed tickets. We seed 2 new + 1 closed ticket.
	dir := t.TempDir()
	stPath := filepath.Join(dir, "events.db")
	tkPath := filepath.Join(dir, "tickets.db")
	ctx := context.Background()
	st, err := store.Open(ctx, stPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	tk, err := ticket.Open(ctx, tkPath)
	if err != nil {
		t.Fatalf("open ticket: %v", err)
	}
	defer tk.Close()
	now := time.Now().UnixMilli()
	for i, stt := range []ticket.State{ticket.StateNew, ticket.StateNew, ticket.StateClosed} {
		_, err := tk.Create(ctx, ticket.Ticket{
			ID:          "T-" + string(rune('A'+i)),
			Title:       "ticket " + string(rune('A'+i)),
			Subject:     "subj",
			Axis:        "manual",
			Severity:    "info",
			Priority:    ticket.PriorityP1,
			State:       stt,
			Source:      "manual",
			CreatedAtMs: now,
			UpdatedAtMs: now,
			MachineID:   "test",
		})
		if err != nil {
			t.Fatalf("create ticket: %v", err)
		}
	}
	in, err := score.CollectInputs(ctx, st, tk)
	if err != nil {
		t.Fatalf("collect: %v", err)
	}
	if in.OpenTickets != 2 {
		t.Fatalf("open tickets want 2 got %d", in.OpenTickets)
	}
	if in.ClosedTickets != 1 {
		t.Fatalf("closed tickets want 1 got %d", in.ClosedTickets)
	}
}

func TestScoreCompute_DeterministicAcrossRuns(t *testing.T) {
	// Same input → same output. The score function must be
	// side-effect-free.
	win := scoreTestNowMs - int64((5*time.Minute).Milliseconds())
	evs := []store.Event{
		mkEvent("his-sql", "register", "", win+1_000),
		mkEvent("his-sql", "pay", "", win+2_000),
		mkEvent("syslog", "heartbeat", "d1", win+3_000),
	}
	in := score.Inputs{
		WindowEvents:  evs,
		WindowStartMs: win,
		NowMs:         scoreTestNowMs,
		OpenTickets:   1,
		ClosedTickets: 4,
	}
	h1 := score.Compute(in)
	h2 := score.Compute(in)
	if h1.OverallScore != h2.OverallScore {
		t.Fatalf("non-deterministic: %.2f vs %.2f", h1.OverallScore, h2.OverallScore)
	}
	if h1.SubScores != h2.SubScores {
		t.Fatalf("sub-scores not stable")
	}
	if h1.Details != h2.Details {
		t.Fatalf("details not stable")
	}
}

// contains is a tiny helper — strings.Contains pulls in no extras
// but having a name mirrors the spec's readability requirement.
func contains(haystack, needle string) bool {
	return len(haystack) >= len(needle) && (haystack == needle ||
		indexOf(haystack, needle) >= 0)
}

func indexOf(haystack, needle string) int {
outer:
	for i := 0; i+len(needle) <= len(haystack); i++ {
		for j := 0; j < len(needle); j++ {
			if haystack[i+j] != needle[j] {
				continue outer
			}
		}
		return i
	}
	return -1
}

// _ = os.Getenv suppresses "imported but not used" if the helper
// is ever removed; the package itself does not depend on env vars.
var _ = os.Getenv
