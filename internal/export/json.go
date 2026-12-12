// Package export — json.go: JSON encoding helpers for the
// /api/export/* endpoints (T28).
//
// Three concerns this file addresses:
//
//   1. **Stable key order**. encoding/json sorts map keys, so
//      passing a struct slice is fine — the keys come from the
//      struct tags in declaration order. We pass []EventRow /
//      []AlertRow / []TicketRow (not raw []store.Event) so the
//      JSON contract is decoupled from the store package.
//
//   2. **Optional gzip**. Large weekly CSVs and 7-day event
//      exports can exceed 200KB. The handler checks ?gzip=1 and
//      wraps the writer in gzip.NewWriter; we set
//      Content-Encoding: gzip and a .gz suffix in the
//      Content-Disposition so curl --compressed and a browser
//      "save as" both behave.
//
//   3. **Top-level wrapper**. JSON consumers expect a stable
//      shape; we emit {"rows": [...], "count": N, "format": "json"}
//      so the consumer can detect "no data" without parsing
//      the array length. The wrapper is also what the audit
//      row's "rows" count reads.
package export

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
)

// jsonWrapper is the top-level shape every JSON export emits.
// Adding fields here is a non-breaking change for forward-
// compatible consumers; renaming or removing fields is a v2.
type jsonWrapper struct {
	Format string      `json:"format"`
	Count  int         `json:"count"`
	Rows   interface{} `json:"rows"`
}

// WriteEventsJSON serialises the given event rows as JSON. When
// gzip is true the output is gzip-compressed and the caller MUST
// set Content-Encoding: gzip on the response.
func WriteEventsJSON(w io.Writer, rows []EventRow, gzip bool) error {
	return writeJSONWrapped(w, "json", rows, gzip)
}

// WriteAlertsJSON serialises alert rows.
func WriteAlertsJSON(w io.Writer, rows []AlertRow, gzip bool) error {
	return writeJSONWrapped(w, "json", rows, gzip)
}

// WriteTicketsJSON serialises ticket rows.
func WriteTicketsJSON(w io.Writer, rows []TicketRow, gzip bool) error {
	return writeJSONWrapped(w, "json", rows, gzip)
}

// writeJSONWrapped emits the standard {format, count, rows}
// envelope. The gzip parameter selects the encoding chain; the
// HTTP handler decides whether to set the response header.
func writeJSONWrapped(w io.Writer, format string, rows interface{}, gz bool) error {
	var out io.Writer = w
	var zw *gzip.Writer
	if gz {
		zw = gzip.NewWriter(w)
		out = zw
	}
	// Use an Encoder so we can disable HTML escaping (<, >, &) —
	// the on-call pasting JSON into OA doesn't want &amp; in
	// their description fields.
	enc := json.NewEncoder(out)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	payload := jsonWrapper{
		Format: format,
		Count:  countOf(rows),
		Rows:   rows,
	}
	if err := enc.Encode(payload); err != nil {
		return fmt.Errorf("json: encode: %w", err)
	}
	if zw != nil {
		if err := zw.Close(); err != nil {
			return fmt.Errorf("json: gzip close: %w", err)
		}
	}
	return nil
}

// countOf returns the length of any slice-like value via type
// switch. Anything else returns 0 — the audit row gets a 0
// "rows" rather than panicking on a malformed payload.
func countOf(v interface{}) int {
	switch x := v.(type) {
	case []EventRow:
		return len(x)
	case []AlertRow:
		return len(x)
	case []TicketRow:
		return len(x)
	default:
		return 0
	}
}
