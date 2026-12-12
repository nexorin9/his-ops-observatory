// Package export — csv.go: CSV encoding helpers for the /api/export/*
// download endpoints (T28).
//
// All CSV writers prepend a UTF-8 BOM (0xEF 0xBB 0xBF) so that
// Microsoft Excel on Windows opens the file with the correct code
// page. Without the BOM, Excel mis-interprets Chinese characters
// (the dashboard's typical user) and the operator sees gibberish in
// the first column.
//
// Each WriterXxx method takes a fully-loaded row slice (events,
// alerts, or tickets) and writes a stable column order. The column
// order is part of the public contract: changing the order would
// break the dashboard's "auto-fit" import. If you need to add a
// column, append to the end of the header slice.
package export

import (
	"encoding/csv"
	"fmt"
	"io"
	"strconv"
	"time"
)

// utf8BOM is the three-byte prefix that tells Excel the file is
// UTF-8. Written verbatim before the header row.
var utf8BOM = []byte{0xEF, 0xBB, 0xBF}

// eventHeader / alertHeader / ticketHeader define the column
// order for the three row types. Keep these in sync with the
// corresponding struct JSON tags — the file produced here is
// what the operator will open in Excel after /api/export/*.
var (
	eventHeader = []string{
		"ts_ms", "ts_iso", "source", "biz_type",
		"count", "amount_total", "device_id",
		"seq", "machine_id", "raw",
	}
	alertHeader = []string{
		"id", "axis", "subject", "severity",
		"message", "metric", "value", "threshold",
		"window_ms", "detected_at", "idem_key",
	}
	ticketHeader = []string{
		"id", "title", "subject", "axis",
		"severity", "priority", "state", "source",
		"alert_ref", "assignee", "machine_id",
		"created_at_ms", "updated_at_ms", "description",
	}
)

// WriteEventsCSV writes a UTF-8-BOM-prefixed CSV for the given
// event rows. An empty input still emits a header row so the
// operator can tell "no data" from "broken file".
func WriteEventsCSV(w io.Writer, rows []EventRow) error {
	if _, err := w.Write(utf8BOM); err != nil {
		return fmt.Errorf("csv: write bom: %w", err)
	}
	cw := csv.NewWriter(w)
	if err := cw.Write(eventHeader); err != nil {
		return fmt.Errorf("csv: write header: %w", err)
	}
	for i := range rows {
		r := &rows[i]
		rec := []string{
			strconv.FormatInt(r.TsMs, 10),
			msToISO(r.TsMs),
			r.Source,
			r.BizType,
			strconv.FormatInt(r.Count, 10),
			strconv.FormatInt(r.AmountTotal, 10),
			r.DeviceID,
			strconv.FormatInt(r.Seq, 10),
			r.MachineID,
			r.Raw,
		}
		if err := cw.Write(rec); err != nil {
			return fmt.Errorf("csv: write event row %d: %w", i, err)
		}
	}
	cw.Flush()
	return cw.Error()
}

// WriteAlertsCSV writes a UTF-8-BOM-prefixed CSV for the given
// alert rows. DetectedAt is normalised to RFC3339Nano UTC so
// the on-call can sort by column in Excel without per-locale
// surprises.
func WriteAlertsCSV(w io.Writer, rows []AlertRow) error {
	if _, err := w.Write(utf8BOM); err != nil {
		return fmt.Errorf("csv: write bom: %w", err)
	}
	cw := csv.NewWriter(w)
	if err := cw.Write(alertHeader); err != nil {
		return fmt.Errorf("csv: write header: %w", err)
	}
	for i := range rows {
		r := &rows[i]
		detected := ""
		if !r.DetectedAt.IsZero() {
			detected = r.DetectedAt.UTC().Format(time.RFC3339Nano)
		}
		rec := []string{
			strconv.FormatInt(r.ID, 10),
			r.Axis,
			r.Subject,
			r.Severity,
			r.Message,
			r.Metric,
			strconv.FormatFloat(r.Value, 'f', -1, 64),
			strconv.FormatFloat(r.Threshold, 'f', -1, 64),
			strconv.FormatInt(r.WindowMs, 10),
			detected,
			r.IdemKey,
		}
		if err := cw.Write(rec); err != nil {
			return fmt.Errorf("csv: write alert row %d: %w", i, err)
		}
	}
	cw.Flush()
	return cw.Error()
}

// WriteTicketsCSV writes a UTF-8-BOM-prefixed CSV for the given
// ticket rows. State and Priority keep their string form (P1 /
// triaged) so the on-call can filter the spreadsheet without
// re-mapping.
func WriteTicketsCSV(w io.Writer, rows []TicketRow) error {
	if _, err := w.Write(utf8BOM); err != nil {
		return fmt.Errorf("csv: write bom: %w", err)
	}
	cw := csv.NewWriter(w)
	if err := cw.Write(ticketHeader); err != nil {
		return fmt.Errorf("csv: write header: %w", err)
	}
	for i := range rows {
		r := &rows[i]
		rec := []string{
			r.ID,
			r.Title,
			r.Subject,
			r.Axis,
			r.Severity,
			string(r.Priority),
			string(r.State),
			r.Source,
			r.AlertRef,
			r.Assignee,
			r.MachineID,
			strconv.FormatInt(r.CreatedAtMs, 10),
			strconv.FormatInt(r.UpdatedAtMs, 10),
			r.Description,
		}
		if err := cw.Write(rec); err != nil {
			return fmt.Errorf("csv: write ticket row %d: %w", i, err)
		}
	}
	cw.Flush()
	return cw.Error()
}

// msToISO converts a millisecond epoch into a stable
// 2006-01-02T15:04:05.000Z string. Zero is emitted as "" so
// the operator can filter blank rows without 0001-01-01 noise.
func msToISO(ms int64) string {
	if ms <= 0 {
		return ""
	}
	return time.UnixMilli(ms).UTC().Format(time.RFC3339Nano)
}
