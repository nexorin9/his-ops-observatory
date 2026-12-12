// Package export — audit.go: structured audit logging for every
// successful /api/export/* download (T28).
//
// Why a dedicated helper:
//   - Every export emits ONE 'export' audit row. The kind is
//     shared across the four endpoints so downstream grep
//     "kind=export" aggregates weekly, ticket, alert and event
//     downloads into one report.
//   - The audit row's "extra" map carries operator identity, the
//     chosen format, the row count, and the time window. The
//     "result" field is "ok" on success, "denied" when the
//     handler short-circuited on a bad parameter (so a noisy
//     probe shows up as "denied" rather than a missing line).
//
// We use the slog-based audit.Audit shortcut (wire.go) instead of
// the older audit.Writer because the wire helper accepts a
// map[string]any and is the same call site every other handler
// uses. The legacy Writer still exists for state-changing events
// (ticket lifecycle) which need stable, alphabetically-sorted
// JSON lines.
package export

import (
	"his-ops-observatory/internal/audit"
)

// logExport writes a single 'export' audit row. The actor and
// userName come from the HTTP layer (auth principal or "anonymous"
// for the unauth path). Format and Kind describe the endpoint
// (e.g. "events" / "csv"); rows is the number of records
// serialised. From/To are passed through when non-empty so the
// downstream query "show me last month's exports for window
// 2026-09-01..2026-09-30" can be answered without joining
// logs/audit.log back to the request.
func logExport(actor, userName, kind, format string, rows int, from, to, state, week, result string) {
	extra := map[string]any{
		"format": format,
		"rows":   rows,
	}
	if from != "" {
		extra["from"] = from
	}
	if to != "" {
		extra["to"] = to
	}
	if state != "" {
		extra["state"] = state
	}
	if week != "" {
		extra["week"] = week
	}
	if userName != "" {
		extra["user"] = userName
	}
	audit.Audit(actor, "export", kind, result, extra)
}

// LogOK is the success-path audit. Called by the HTTP handler
// after the body is fully written to the response writer.
func LogOK(actor, userName, kind, format string, rows int, p ExportParams) {
	logExport(actor, userName, kind, format, rows, p.From, p.To, p.State, p.Week, "ok")
}

// LogDenied is the failure-path audit. Used when a parameter
// validation rejected the request before any rows were emitted.
func LogDenied(actor, userName, kind, format, reason string) {
	audit.Audit(actor, "export", kind, "denied", map[string]any{
		"format": format,
		"reason": reason,
	})
}

// LogError is the unrecoverable-failure audit. Used when the
// underlying store / detect / ticket / weekly read failed
// mid-stream. We still write the audit row so the on-call can
// correlate "I clicked the export and got a 500" with the
// error message in one place.
func LogError(actor, userName, kind, format, errMsg string, p ExportParams) {
	extra := map[string]any{
		"format": format,
		"error":  errMsg,
	}
	if p.From != "" {
		extra["from"] = p.From
	}
	if p.To != "" {
		extra["to"] = p.To
	}
	audit.Audit(actor, "export", kind, "error", extra)
}
