// Package archive — journald.go: journald-style cold-archive writer.
//
// Output format (one record per line, journalctl `-o export`-flavored):
//
//	ts=2026-09-17T03:00:00.123Z prio=6 source=hissql biz_type=register
//	    count=42 amount_total=12345 device_id=printer-01 seq=17
//	    machine_id=hisops-01 message="his-sql register tick"
//
// Why key=value on a single line (vs multi-line journald export):
//   - The hot store's events table is itself flat — fields are
//     columns, raw is the JSON payload. A flat line keeps the on-disk
//     shape one-to-one with the SQLite row, so a `grep ^ts=2026-09-17`
//     in a tail log is enough to pull all entries for a date without
//     re-walking the multi-line structure journald uses natively.
//   - A space-separated, alphabetized field set makes the file
//     diff-friendly for the on-call ("show me today's archive vs
//     yesterday's archive" — `diff` lines up cleanly).
//
// Files are rotated by month into data/archive/YYYY-MM.journald.
// Each new event timestamp opens / appends to its month file. When
// the file rolls over, the previous month's file is optionally
// gzipped to data/archive/YYYY-MM.journald.gz (Compress=true). The
// main path is the un-compressed plain-text file — gzip is opt-in
// for hospitals with retention windows > 12 months.
package archive

import (
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"his-ops-observatory/internal/store"
)

// priority levels (syslog severity, lower = more severe)
const (
	prioError  = 3
	prioWarn   = 4
	prioNotice = 5
	prioInfo   = 6
)

// Writer is a journald-style appender. One Writer per archive
// directory; safe for concurrent use.
type Writer struct {
	dir      string
	mu       sync.Mutex
	cur      *os.File     // current open file
	curMonth string       // YYYY-MM of the file already open
	curGZ    bool         // whether current is the gz variant
	nowFn    func() time.Time
	compress bool
	closed   bool
}

// WriterConfig configures a Writer. Compress enables gzip rollover of
// closed months.
type WriterConfig struct {
	// DataDir is the directory holding data/archive/. The directory
	// and data/archive/ are created on demand.
	DataDir string
	// Compress causes the previous month's file to be gzipped on
	// roll-over. Off by default so the on-call can `tail -f` without
	// remembering `-z | gunzip`.
	Compress bool
	// Clock is the test seam; nil falls back to time.Now.
	Clock func() time.Time
}

// NewWriter opens a Writer rooted at cfg.DataDir + "/archive".
// The directory is created if missing.
func NewWriter(cfg WriterConfig) (*Writer, error) {
	if cfg.DataDir == "" {
		return nil, fmt.Errorf("archive: DataDir is empty")
	}
	dir := filepath.Join(cfg.DataDir, "archive")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("archive: mkdir %s: %w", dir, err)
	}
	nowFn := cfg.Clock
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Writer{
		dir:      dir,
		nowFn:    nowFn,
		compress: cfg.Compress,
	}, nil
}

// Write appends one event to the month file derived from its
// timestamp. Returns the full file path written to.
func (w *Writer) Write(ev store.Event) (string, error) {
	ts := tsFromMs(ev.TsMs, w.nowFn)
	monthKey := ts.Format("2006-01")
	priority := priorityFor(ev)
	line := formatLine(ev, ts, priority)
	path := filepath.Join(w.dir, monthKey+".journald")

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return "", fmt.Errorf("archive: writer is closed")
	}
	if w.cur == nil || w.curMonth != monthKey {
		if w.cur != nil {
			// Closing last month: optionally gzip.
			if err := w.cur.Close(); err != nil {
				return "", fmt.Errorf("archive: close prev: %w", err)
			}
			if w.compress {
				if err := gzipFile(filepath.Join(w.dir, w.curMonth+".journald")); err != nil {
					return "", fmt.Errorf("archive: gzip %s: %w", w.curMonth, err)
				}
			}
		}
		f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return "", fmt.Errorf("archive: open %s: %w", path, err)
		}
		w.cur = f
		w.curMonth = monthKey
		w.curGZ = false
	}
	if _, err := io.WriteString(w.cur, line); err != nil {
		return "", fmt.Errorf("archive: write: %w", err)
	}
	return path, nil
}

// Close flushes and closes the current file. Idempotent.
func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	if w.cur == nil {
		return nil
	}
	if err := w.cur.Close(); err != nil {
		return fmt.Errorf("archive: close: %w", err)
	}
	w.cur = nil
	return nil
}

// Dir returns the archive directory (data/archive under the project).
func (w *Writer) Dir() string {
	return w.dir
}

// ListMonths returns the sorted list of month file names currently
// present in the archive directory (both .journald and .journald.gz
// variants). Used by the retention pruner.
func (w *Writer) ListMonths() ([]string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	entries, err := os.ReadDir(w.dir)
	if err != nil {
		return nil, fmt.Errorf("archive: read dir: %w", err)
	}
	months := make([]string, 0, len(entries))
	for _, e := range entries {
		name := e.Name()
		if strings.HasSuffix(name, ".journald") {
			months = append(months, strings.TrimSuffix(name, ".journald"))
		} else if strings.HasSuffix(name, ".journald.gz") {
			months = append(months, strings.TrimSuffix(name, ".journald.gz"))
		}
	}
	sort.Strings(months)
	return months, nil
}

// priorityFor picks a syslog priority based on the event biz_type /
// severity. The mapping is intentionally coarse — the on-call only
// uses it to grep "show me error-archive rows from October".
func priorityFor(ev store.Event) int {
	if ev.BizType == "error" {
		return prioError
	}
	if ev.Count == 0 {
		return prioWarn
	}
	return prioInfo
}

// tsFromMs converts a millisecond epoch into a time.Time. Falls
// back to the injected clock for the "now" component when ms is 0.
func tsFromMs(ms int64, nowFn func() time.Time) time.Time {
	if ms <= 0 {
		return nowFn().UTC()
	}
	return time.UnixMilli(ms).UTC()
}

// formatLine renders a single journald-style record, alphabetised
// fields, with values quoted only when they contain spaces / quotes
// (e.g. message). Returns the line WITH a trailing \n.
func formatLine(ev store.Event, ts time.Time, prio int) string {
	fields := map[string]string{
		"ts":           ts.Format(time.RFC3339Nano),
		"prio":         strconv.Itoa(prio),
		"source":       ev.Source,
		"biz_type":     ev.BizType,
		"count":        strconv.FormatInt(ev.Count, 10),
		"amount_total": strconv.FormatInt(ev.AmountTotal, 10),
		"device_id":    ev.DeviceID,
		"seq":          strconv.FormatInt(ev.Seq, 10),
		"machine_id":   ev.MachineID,
	}
	if ev.Raw != "" {
		fields["message"] = ev.Raw
	}
	keys := make([]string, 0, len(fields))
	for k := range fields {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var sb strings.Builder
	for i, k := range keys {
		if i > 0 {
			sb.WriteByte(' ')
		}
		sb.WriteString(k)
		sb.WriteByte('=')
		sb.WriteString(quoteIfNeeded(fields[k]))
	}
	sb.WriteByte('\n')
	return sb.String()
}

// quoteIfNeeded wraps the value in double quotes when it contains
// whitespace or a quote, escaping inner quotes. journald's wire
// format requires this for any value with a space.
func quoteIfNeeded(s string) string {
	if s == "" {
		return `""`
	}
	needs := false
	for _, r := range s {
		if r == ' ' || r == '\t' || r == '"' || r == '\n' || r == '=' {
			needs = true
			break
		}
	}
	if !needs {
		return s
	}
	var sb strings.Builder
	sb.WriteByte('"')
	for _, r := range s {
		if r == '"' || r == '\\' {
			sb.WriteByte('\\')
		}
		sb.WriteRune(r)
	}
	sb.WriteByte('"')
	return sb.String()
}

// gzipFile compresses src to src + ".gz", removing the source on
// success. Best-effort: a failure leaves the source in place.
func gzipFile(src string) error {
	if _, err := os.Stat(src); err != nil {
		return err
	}
	dst := src + ".gz"
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	zw := gzip.NewWriter(out)
	if _, err := io.Copy(zw, in); err != nil {
		_ = zw.Close()
		_ = out.Close()
		_ = os.Remove(dst)
		return err
	}
	if err := zw.Close(); err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	return os.Remove(src)
}
