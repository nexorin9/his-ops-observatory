// Package score — alert.go: health-degradation long-window check.
//
// Detect rules fire on a single event in the 5-minute window; the
// /api/health check runs every 5s but no detect-style rule can
// express "the daily composite has been < 60 for 3 consecutive
// days". That is a slow-burn signal that needs a different
// perspective:
//
//   - Trigger window: the last 3 history points (calendar days).
//   - Threshold:      overall_score < 60 on all 3 days.
//   - Output:         a single audit "health-degraded" row + a
//                     Feishu card so the on-call sees it the same
//                     way they see a channel-flap alert.
//
// The check is idempotent within a day: an extra /api/health hit
// does not re-fire because the history already contains the same
// overall_score for the day. The Feishu card carries the 3-day
// summary in the body so the on-call can paste it into a 院内 OA
// 工单 without further context.
package score

import (
	"fmt"
	"time"

	"his-ops-observatory/internal/alert"
	"his-ops-observatory/internal/audit"
	"his-ops-observatory/internal/detect"
)

// DegradedThreshold is the per-day cutoff below which a history
// point is considered "degraded". 60 is the "warning" line of the
// composite score: above 80 the dashboard renders green, 60-80 is
// yellow, below 60 is red. We pick 60 (not 80) to avoid alert
// fatigue: a single yellow day is not a 科级告警, three reds are.
const DegradedThreshold = 60.0

// DegradedDays is the consecutive-day window for the trigger.
const DegradedDays = 3

// CheckConsecutiveDegraded returns true when the last `days`
// history points all have an overall_score strictly below
// `threshold`. A history shorter than `days` returns false (we
// cannot prove a 3-day pattern with 2 points). A history with
// non-consecutive dates (e.g. a gap day) returns false — the
// trigger is *consecutive* days, not "any 3 days out of N".
func CheckConsecutiveDegraded(history []HistoryPoint, threshold float64, days int) bool {
	if len(history) < days || days <= 0 {
		return false
	}
	tail := history[len(history)-days:]
	// Verify dates are consecutive (each step exactly 1 day).
	for i := 1; i < len(tail); i++ {
		prev, err1 := time.Parse("2006-01-02", tail[i-1].Date)
		cur, err2 := time.Parse("2006-01-02", tail[i].Date)
		if err1 != nil || err2 != nil {
			return false
		}
		if cur.Sub(prev) != 24*time.Hour {
			return false
		}
	}
	for _, p := range tail {
		if p.OverallScore >= threshold {
			return false
		}
	}
	return true
}

// TriggerDegradedAlert writes a health-degraded audit row and
// enqueues a Feishu card. Safe to call with a nil alertQueue (the
// audit row is still written — the operator can still see the
// trigger in /api/audit, only the phone push is skipped). Returns
// nil when the trigger was not fired (so the caller can log a
// "checked, ok" line), and a non-nil error when something failed.
func TriggerDegradedAlert(history []HistoryPoint, alertQueue *alert.Queue) error {
	if !CheckConsecutiveDegraded(history, DegradedThreshold, DegradedDays) {
		return nil
	}
	tail := history[len(history)-DegradedDays:]
	// Build a single idem key per (date, threshold) so a daily
	// re-fire of /api/health does not produce duplicate Feishu
	// cards within the same day.
	idemKey := fmt.Sprintf("health-degraded-%s", tail[len(tail)-1].Date)
	subject := fmt.Sprintf("健康分连续 %d 天 < %.0f（%s）", DegradedDays, DegradedThreshold, tail[len(tail)-1].Date)
	// Audit row first (slog-JSON) so the operator can see the
	// trigger in the audit log even when Feishu is down.
	audit.Audit("health-score", "health.degraded", idemKey, "warn", map[string]any{
		"consecutive_days": DegradedDays,
		"threshold":        DegradedThreshold,
		"latest_date":      tail[len(tail)-1].Date,
		"scores":           scoreSeries(tail),
	})
	if alertQueue == nil {
		return nil
	}
	now := time.Now()
	threshold := DegradedThreshold
	axis := detect.AxisInterface // closest existing axis — health is a rollup
	a := detect.Alert{
		IdemKey:    idemKey,
		Axis:       axis,
		Severity:   "warn",
		Subject:    subject,
		Metric:     "composite_health",
		Threshold:  threshold,
		DetectedAt: now,
	}
	if err := alertQueue.Enqueue(a); err != nil {
		// Enqueue failure is non-fatal — the audit row already
		// captured the trigger. Return the error so the caller
		// can log it.
		return fmt.Errorf("health-degraded enqueue: %w", err)
	}
	return nil
}

// scoreSeries is a compact "d1=82.3,d2=71.4,d3=55.0" string used in
// the audit extras and (by BuildCard) in the Feishu card body.
func scoreSeries(pts []HistoryPoint) string {
	if len(pts) == 0 {
		return ""
	}
	out := ""
	for i, p := range pts {
		if i > 0 {
			out += ","
		}
		out += p.Date + "=" + fmt.Sprintf("%.1f", p.OverallScore)
	}
	return out
}
