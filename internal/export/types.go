// Package export — types.go: row types and request/response
// shapes for the four /api/export/* endpoints (T28).
//
// The export handlers sit one layer above store/ticket/detect/weekly
// — they read from those subsystems and re-shape the rows into the
// flat column lists that CSV/JSON consumers (Excel, a downstream
// audit script, the on-call pasting into OA) expect.
//
// Three principles:
//
//   1. **Stable column order**. The header slice in csv.go is part
//      of the public contract; changing it breaks the dashboard's
//      auto-fit import. New fields go to the end.
//
//   2. **No internal pointer types**. EventRow/AlertRow/TicketRow
//      are value-typed so a JSON marshaler cannot accidentally
//      re-traverse the live store and produce different JSON for
//      the same input.
//
//   3. **Time as both ms and ISO**. The CSV has a "ts_ms" column
//      AND a "ts_iso" column — Excel sorts the ms column
//      numerically while the iso column is human-readable in the
//      filter bar. JSON consumers get only the ISO string (one
//      canonical form).
package export

import (
	"time"

	"his-ops-observatory/internal/detect"
	"his-ops-observatory/internal/store"
	"his-ops-observatory/internal/ticket"
)

// EventRow is the flat row used for both CSV and JSON output of
// /api/export/events. The CSV writer reads each field by name; the
// JSON writer uses the struct tags.
type EventRow struct {
	TsMs        int64  `json:"ts_ms"`
	Source      string `json:"source"`
	BizType     string `json:"biz_type"`
	Count       int64  `json:"count"`
	AmountTotal int64  `json:"amount_total"`
	DeviceID    string `json:"device_id"`
	Seq         int64  `json:"seq"`
	MachineID   string `json:"machine_id"`
	Raw         string `json:"raw,omitempty"`
}

// FromEvent converts a store.Event to an EventRow. We copy every
// field so the row can outlive the caller's scope and the JSON
// encoder never re-reads the SQLite cursor.
func FromEvent(e store.Event) EventRow {
	return EventRow{
		TsMs:        e.TsMs,
		Source:      e.Source,
		BizType:     e.BizType,
		Count:       e.Count,
		AmountTotal: e.AmountTotal,
		DeviceID:    e.DeviceID,
		Seq:         e.Seq,
		MachineID:   e.MachineID,
		Raw:         e.Raw,
	}
}

// AlertRow is the flat row for /api/export/alerts. The DetectAt
// field is a time.Time (not int64 ms) because alerts are written
// in fixed UTC and JSON/CSV consumers usually display the wall
// clock; the CSV writer converts via RFC3339Nano and the JSON
// writer uses time.Time's default RFC3339.
type AlertRow struct {
	ID         int64     `json:"id"`
	Axis       string    `json:"axis"`
	Subject    string    `json:"subject"`
	Severity   string    `json:"severity"`
	Message    string    `json:"message"`
	Metric     string    `json:"metric"`
	Value      float64   `json:"value"`
	Threshold  float64   `json:"threshold"`
	WindowMs   int64     `json:"window_ms"`
	DetectedAt time.Time `json:"detected_at"`
	IdemKey    string    `json:"idem_key"`
}

// FromAlert converts a detect.Alert to an AlertRow. The struct is
// re-shaped (not aliased) so the export package can evolve its
// JSON contract independently of the detect package.
func FromAlert(a detect.Alert) AlertRow {
	return AlertRow{
		ID:         a.ID,
		Axis:       a.Axis,
		Subject:    a.Subject,
		Severity:   a.Severity,
		Message:    a.Message,
		Metric:     a.Metric,
		Value:      a.Value,
		Threshold:  a.Threshold,
		WindowMs:   a.WindowMs,
		DetectedAt: a.DetectedAt,
		IdemKey:    a.IdemKey,
	}
}

// TicketRow is the flat row for /api/export/tickets. Priority and
// State are kept as their string types (P1 / new / triaged) so
// the operator can filter the spreadsheet directly.
type TicketRow struct {
	ID          string        `json:"id"`
	Title       string        `json:"title"`
	Subject     string        `json:"subject"`
	Axis        string        `json:"axis"`
	Severity    string        `json:"severity"`
	Priority    ticket.Priority `json:"priority"`
	State       ticket.State  `json:"state"`
	Source      string        `json:"source"`
	AlertRef    string        `json:"alert_ref,omitempty"`
	Assignee    string        `json:"assignee,omitempty"`
	MachineID   string        `json:"machine_id,omitempty"`
	CreatedAtMs int64         `json:"created_at_ms"`
	UpdatedAtMs int64         `json:"updated_at_ms"`
	Description string        `json:"description,omitempty"`
}

// FromTicket converts a ticket.Ticket to a TicketRow.
func FromTicket(t ticket.Ticket) TicketRow {
	return TicketRow{
		ID:          t.ID,
		Title:       t.Title,
		Subject:     t.Subject,
		Axis:        t.Axis,
		Severity:    t.Severity,
		Priority:    t.Priority,
		State:       t.State,
		Source:      t.Source,
		AlertRef:    t.AlertRef,
		Assignee:    t.Assignee,
		MachineID:   t.MachineID,
		CreatedAtMs: t.CreatedAtMs,
		UpdatedAtMs: t.UpdatedAtMs,
		Description: t.Description,
	}
}

// FromEvents is a small helper that maps a slice of store.Event
// to []EventRow without an intermediate loop in the handler.
func FromEvents(in []store.Event) []EventRow {
	out := make([]EventRow, len(in))
	for i := range in {
		out[i] = FromEvent(in[i])
	}
	return out
}

// FromAlerts maps a slice of detect.Alert to []AlertRow.
func FromAlerts(in []detect.Alert) []AlertRow {
	out := make([]AlertRow, len(in))
	for i := range in {
		out[i] = FromAlert(in[i])
	}
	return out
}

// FromTickets maps a slice of ticket.Ticket to []TicketRow.
func FromTickets(in []ticket.Ticket) []TicketRow {
	out := make([]TicketRow, len(in))
	for i := range in {
		out[i] = FromTicket(in[i])
	}
	return out
}

// ExportParams captures the parsed query parameters shared by all
// four /api/export/* handlers. Format is normalised to lower case
// before use; the From/To/State fields are the same keys the
// query handlers use, so the operator can copy-paste filters
// between /api/events and /api/export/events.
type ExportParams struct {
	Format  string // csv | json | md (weekly only)
	From    string // free-form (parsed in handler)
	To      string // free-form (parsed in handler)
	State   string // ticket state filter
	Severity string // alert severity filter
	Axis    string // alert axis filter
	Limit   int    // 0 means "use default"
	Week    string // weekly-only: ISO label like 2026-W41
	Gzip    bool   // ?gzip=1 enables Content-Encoding: gzip
}

// HasTimeFilter reports whether the handler should apply a
// from/to window. Used to decide whether to add the "from" / "to"
// keys to the audit row.
func (p ExportParams) HasTimeFilter() bool {
	return p.From != "" || p.To != ""
}
