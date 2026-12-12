// Package query — common.go: shared time-parsing helpers for the
// four /api/{events,alerts,tickets,incidents} handlers (T25).
//
// The dashboard and the operator CLI both want two flavours of
// "give me rows from a window":
//
//   - parseTimeMs -> Unix milliseconds (int64). Used by the event
//     and incident paths because the store schema stores ts_ms /
//     detected_at_ms as int64 (cheaper indexes, no timezone math
//     at write time).
//
//   - parseTimeParam -> time.Time. Used by the alert path because
//     the JSONL log records the alert as a full time.Time and we
//     want to compare against the same field type without an extra
//     conversion round-trip.
//
// Accepted forms (both helpers):
//
//   * ""              -> zero value (no filter)
//   * RFC3339Nano     -> "2026-10-17T12:00:00.000Z" or with offset
//   * RFC3339         -> "2026-10-17T12:00:00Z"
//   * YYYY-MM-DD      -> "2026-10-17" (00:00:00 UTC)
//   * YYYY-MM-DD HH:MM[:SS] -> "2026-10-17 12:00:00"
//
// The YYYY-MM-DD form is convenient for the dashboard's date
// picker (it sends a date, not a full timestamp). Anything else
// returns 400 to the handler.
package query

import (
	"errors"
	"strconv"
	"strings"
	"time"
)

// timeLayouts lists the layouts we accept, in the order the
// handlers will try them. The zero value (empty string) is
// handled by the caller and never reaches time.Parse.
var timeLayouts = []string{
	time.RFC3339Nano,
	time.RFC3339,
	"2006-01-02 15:04:05",
	"2006-01-02 15:04",
	"2006-01-02",
}

// parseTimeParam converts a query-string time into time.Time.
// An empty input returns the zero time and a nil error; an
// unparseable input returns a non-nil error.
func parseTimeParam(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, nil
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.UTC(), nil
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UTC(), nil
	}
	if t, err := time.Parse("2006-01-02 15:04:05", s); err == nil {
		return t.UTC(), nil
	}
	if t, err := time.Parse("2006-01-02 15:04", s); err == nil {
		return t.UTC(), nil
	}
	if t, err := time.Parse("2006-01-02", s); err == nil {
		return t.UTC(), nil
	}
	return time.Time{}, errors.New("unsupported time format: " + s)
}

// parseTimeMs converts a query-string time into Unix milliseconds
// (int64). An empty input returns 0 (meaning "no lower bound") and
// a nil error. YYYY-MM-DD is interpreted as 00:00:00 UTC of that
// day; the YYYY-MM-DD HH:MM[:SS] form is converted in UTC.
func parseTimeMs(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, nil
	}
	if t, err := parseTimeParam(s); err == nil {
		return t.UnixMilli(), nil
	}
	// Some clients send a bare millisecond integer. Be lenient
	// but require it to be plausible (post-2010, pre-2100).
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		if n > 1262304000000 && n < 4102444800000 {
			return n, nil
		}
		return 0, errors.New("ms epoch out of range: " + s)
	}
	return 0, errors.New("unsupported time format: " + s)
}
