// Package score — alert_test.go: unit tests for the slow-burn
// health-degradation trigger. The integration test in
// tests/score_t27_test.go covers the full audit/Feishu path; this
// file exercises the pure decision function CheckConsecutiveDegraded
// and the helper scoreSeries.
package score

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

// TestAlertUnit_ThreeDaysBelow_Fires covers the textbook 3-day
// consecutive-below pattern.
func TestAlertUnit_ThreeDaysBelow_Fires(t *testing.T) {
	hist := []HistoryPoint{
		{Date: "2026-10-15", OverallScore: 70.0},
		{Date: "2026-10-16", OverallScore: 55.0},
		{Date: "2026-10-17", OverallScore: 45.0},
		{Date: "2026-10-18", OverallScore: 40.0},
	}
	if !CheckConsecutiveDegraded(hist, DegradedThreshold, DegradedDays) {
		t.Fatalf("expected trigger for tail 3 days all <60")
	}
}

// TestAlertUnit_OnlyTwoDays_NoFire rejects when the history is
// shorter than the required window.
func TestAlertUnit_OnlyTwoDays_NoFire(t *testing.T) {
	hist := []HistoryPoint{
		{Date: "2026-10-17", OverallScore: 50.0},
		{Date: "2026-10-18", OverallScore: 50.0},
	}
	if CheckConsecutiveDegraded(hist, DegradedThreshold, DegradedDays) {
		t.Fatalf("2-day history must not trigger 3-day rule")
	}
}

// TestAlertUnit_GapDay_NoFire requires the 3 dates to be
// calendar-adjacent. A gap day breaks the chain.
func TestAlertUnit_GapDay_NoFire(t *testing.T) {
	hist := []HistoryPoint{
		{Date: "2026-10-15", OverallScore: 50.0},
		{Date: "2026-10-17", OverallScore: 50.0}, // 16th is missing — gap day
		{Date: "2026-10-18", OverallScore: 50.0},
	}
	if CheckConsecutiveDegraded(hist, DegradedThreshold, DegradedDays) {
		t.Fatalf("gap day in tail must break the consecutive chain")
	}
}

// TestAlertUnit_OneDayAbove_NoFire: any single day above the
// threshold within the tail breaks the trigger.
func TestAlertUnit_OneDayAbove_NoFire(t *testing.T) {
	hist := []HistoryPoint{
		{Date: "2026-10-16", OverallScore: 50.0},
		{Date: "2026-10-17", OverallScore: 70.0}, // above
		{Date: "2026-10-18", OverallScore: 50.0},
	}
	if CheckConsecutiveDegraded(hist, DegradedThreshold, DegradedDays) {
		t.Fatalf("a day >= threshold must break the chain")
	}
}

// TestAlertUnit_ScoreSeries_Format asserts the audit-friendly
// "d1=82.3,d2=71.4,d3=55.0" rendering used in the Feishu card.
func TestAlertUnit_ScoreSeries_Format(t *testing.T) {
	pts := []HistoryPoint{
		{Date: "2026-10-16", OverallScore: 82.3},
		{Date: "2026-10-17", OverallScore: 71.4},
		{Date: "2026-10-18", OverallScore: 55.0},
	}
	got := scoreSeries(pts)
	want := "2026-10-16=82.3,2026-10-17=71.4,2026-10-18=55.0"
	if got != want {
		t.Fatalf("scoreSeries want %q got %q", want, got)
	}
}

// TestAlertUnit_TriggerDegradedAlert_NilQueue writes the audit
// row only (no Feishu) when the alert queue is nil. The test
// captures the audit bytes via a Writer that points at a buffer
// inside the test process — the package-level audit.Audit uses
// the package-level Writer, so we re-route it via a side channel
// is not possible. Instead we exercise the decision branch and
// assert no panic.
func TestAlertUnit_TriggerDegradedAlert_NilQueue(t *testing.T) {
	hist := []HistoryPoint{
		{Date: "2026-10-16", OverallScore: 50.0},
		{Date: "2026-10-17", OverallScore: 50.0},
		{Date: "2026-10-18", OverallScore: 50.0},
	}
	// Nil queue: must not panic, must return nil.
	if err := TriggerDegradedAlert(hist, nil); err != nil {
		t.Fatalf("nil queue trigger: %v", err)
	}
	// Non-trigger case (tail 1 day above): must also return nil.
	ok := []HistoryPoint{
		{Date: "2026-10-17", OverallScore: 50.0},
		{Date: "2026-10-18", OverallScore: 80.0},
	}
	if err := TriggerDegradedAlert(ok, nil); err != nil {
		t.Fatalf("non-trigger case: %v", err)
	}
}

// TestAlertUnit_HistoryPointRoundTrip ensures the on-disk JSON
// shape parses cleanly into HistoryPoint and back. This is the
// contract AppendToday → LoadHistory depends on.
func TestAlertUnit_HistoryPointRoundTrip(t *testing.T) {
	orig := HistoryPoint{
		Date:         "2026-10-18",
		OverallScore: 82.5,
		Interface:    90.0,
		Channel:      71.0,
		Ticket:       86.0,
	}
	b, err := json.Marshal(orig)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var got HistoryPoint
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got != orig {
		t.Fatalf("round trip mismatch: orig=%+v got=%+v", orig, got)
	}
}

// TestAlertUnit_HistoryPointJSONLLine ensures the on-disk format
// is a single line with no embedded newline (so JSONL parsers
// like the one in history.go can split safely).
func TestAlertUnit_HistoryPointJSONLLine(t *testing.T) {
	pt := HistoryPoint{Date: "2026-10-18", OverallScore: 75.0}
	b, _ := json.Marshal(pt)
	if bytes.Contains(b, []byte{'\n'}) {
		t.Fatalf("JSONL line must not contain raw newline: %s", string(b))
	}
	// Round trip via the line-splitting heuristic used in
	// loadHistoryNoLock: split on \n and re-parse each part.
	for _, line := range strings.Split(string(b)+"\n", "\n") {
		if line == "" {
			continue
		}
		var got HistoryPoint
		if err := json.Unmarshal([]byte(line), &got); err != nil {
			t.Fatalf("split-parse: %v", err)
		}
	}
}
