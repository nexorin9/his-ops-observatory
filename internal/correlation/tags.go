// Package correlation — tags.go: attribution label rendering and
// incident-to-alert bridging.
//
// The attribution label is the single line a 值守员 sees in the
// Feishu card header. It must be short (≤24 字) and name both halves
// of the cause-effect so the receiver can route the page in one
// glance without reading the structured fields. The template is
// "${system}接口超时 + ${channel}抖动" — kept narrow on purpose: a
// chain that escapes this template is most likely a multi-system
// outage and deserves an *ad-hoc* card written by a human, not
// another auto-generated page.
//
// The IncidentToAlert() bridge converts a correlated Incident into
// the shape the existing alert queue already understands
// (detect.Alert). This keeps the wiring additive: we don't fork
// the queue, we hand it a higher-severity alert whose IdemKey
// identifies the incident. The Feishu card builder then renders it
// with axis="incident", severity="crit", and the attribution
// label appears in the body so triage stays one-card-per-page.
package correlation

import (
	"strings"
	"time"

	"his-ops-observatory/internal/detect"
)

// attributionMaxLen is the soft limit on the rendered tag. We do not
// hard-fail above this — the rule chain's subject hints are bounded
// by the existing detect.Engine subjects, so the worst case is
// roughly 2 × (label + subject) ≈ 24 Chinese characters. The cap is
// here as a tripwire for a future "support multiple system labels"
// change that might accidentally let a Subject grow without bound.
const attributionMaxLen = 48

// RenderAttribution builds the human-readable label for a correlated
// incident. The format is fixed:
//
//	"${system}接口超时 + ${channel}抖动"
//
// The two halves collapse asymmetrically when the upstream
// detect.Engine did not produce a subject:
//   - system empty: the left half is just "接口超时" (no leading
//     "接口" noun — the trailing 4 chars already say it)
//   - channel empty: the right half is "通道抖动" ("通道" is a
//     place-holder noun for the channel surface, kept so the
//     phrase remains grammatical)
//
// Examples:
//
//	RenderAttribution("his-lis", "收费窗口-printer") -> "his-lis接口超时 + 收费窗口-printer抖动"
//	RenderAttribution("", "channel-A")                 -> "接口超时 + channel-A抖动"
//	RenderAttribution("his-lis", "")                   -> "his-lis接口超时 + 通道抖动"
//	RenderAttribution("", "")                          -> "接口超时 + 通道抖动"
//
// The two halves are separated by a single " + " (space-plus-space)
// so the label is visually scannable in the Feishu card row.
func RenderAttribution(system, channel string) string {
	sysLabel := strings.TrimSpace(system)
	chanLabel := strings.TrimSpace(channel)
	left := "接口超时"
	if sysLabel != "" {
		left = sysLabel + "接口超时"
	}
	right := "通道抖动"
	if chanLabel != "" {
		right = chanLabel + "抖动"
	}
	tag := left + " + " + right
	// Defensive trim: even though our subject hints are bounded,
	// a Subject from a custom detect rule could exceed the cap.
	if len([]rune(tag)) > attributionMaxLen {
		tagRunes := []rune(tag)
		tag = string(tagRunes[:attributionMaxLen])
	}
	return tag
}

// ToAlert converts a correlated Incident into a detect.Alert that
// the existing alert.Queue will accept. The conversion is the only
// way the correlation engine talks to the Feishu pipeline: we keep
// the alert package unaware of the correlation package to avoid a
// cycle, and we keep the correlation package unaware of Feishu
// specifics so the same Incidents flow can be wired to e.g. an
// internal IM webhook in a future task without code change.
//
// Fields:
//
//	Axis     = "incident"          — sentinel axis; not one of
//	                                 interface/channel/rate
//	Subject  = inc.Tag              — the rendered attribution
//	Severity = "crit"               — by spec; correlation collapses
//	                                 a 3-axis outage to one crit
//	Metric   = "chain_match"        — semantic of the alert
//	Value    = float(id)            — numeric position; used by
//	                                 BuildCard's threshold field
//	Threshold = 1.0                 — arbitrary unit; the dashboard
//	                                 uses the id to link back
//	WindowMs = window length        — preserved so the card shows
//	                                 the same 5min context the
//	                                 chain ran over
//	IdemKey  = "inc-" + sig         — stable across retries
//	DetectedAt = inc.DetectedAt     — wall-clock of the chain
func (inc Incident) ToAlert() detect.Alert {
	return detect.Alert{
		IdemKey:    "inc-" + inc.Signature,
		Axis:       "incident",
		Subject:    inc.Tag,
		Severity:   inc.Severity,
		Metric:     "chain_match",
		Value:      float64(inc.ID),
		Threshold:  1.0,
		WindowMs:   DefaultWindowMs,
		DetectedAt: nonZero(inc.DetectedAt),
	}
}

// nonZero returns t unless it is the zero value, in which case it
// returns the current wall-clock. Used so an Incident read back
// from incidents.db that lost its wall-clock (legacy row, manual
// import) still has a sane DetectedAt.
func nonZero(t time.Time) time.Time {
	if t.IsZero() {
		return time.Now().UTC()
	}
	return t.UTC()
}
