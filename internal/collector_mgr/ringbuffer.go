// Package collector_mgr — ring buffer for per-collector recent
// events and errors. /api/collectors/:name reads these to give an
// operator a 30-second look at what a single collector is doing,
// without grepping the slog output or scraping the events table.
//
// Memory: each collector holds at most 20 EventRecord + 5
// ErrorRecord. With 4 collectors that is <1KB. The buffers are
// appended to on every NoteEvent / RecordError call and trimmed
// back to the cap; no allocation after warm-up beyond the cap.
package collector_mgr

import "time"

// Ring-buffer caps. Exposed as consts (not vars) so the test
// fixture can assert against the same values the handler uses.
const (
	// MaxRecentEvents is the per-collector cap on recent event
	// records returned by /api/collectors/:name.
	MaxRecentEvents = 20
	// MaxRecentErrors is the per-collector cap on recent error
	// records returned by /api/collectors/:name.
	MaxRecentErrors = 5
)

// EventRecord is one row in the per-collector recent-events buffer.
// The shape is intentionally smaller than export.EventRow: this
// is what an operator sees at a glance, not what gets persisted.
type EventRecord struct {
	TsMs     int64  `json:"ts_ms"`
	Source   string `json:"source"`
	BizType  string `json:"biz_type,omitempty"`
	DeviceID string `json:"device_id,omitempty"`
	Count    int64  `json:"count,omitempty"`
}

// ErrorRecord is one row in the per-collector recent-errors
// buffer. Only the timestamp and message are kept; the full
// stack lives in the audit log (logs/audit-*.jsonl) for any
// postmortem that needs more.
type ErrorRecord struct {
	TsMs int64  `json:"ts_ms"`
	Err  string `json:"err"`
}

// NoteEvent records one event against the named collector. The
// Manager.IncrementEvent counter (used by /api/collectors/health
// to expose event_count_5min) is also bumped, so the dashboard's
// "running" status flips back from "degraded" if a fresh event
// arrives within the 30s heartbeat window.
//
// The signature mirrors what the Syslog / SNMP / Webhook middleware
// would push once they have parsed the event payload: a structured
// source ("syslog"/"snmp"/"hissql-poll"/"feishu-webhook"), a
// business type (for hissql: "register"/"payment" etc.; for the
// other collectors, the IP-port tuple or device id), and the
// device id. count is the number of rows affected (1 for syslog,
// N for an SNMP walk).
//
// Pass empty strings when the caller has no payload info (e.g.
// the raw webhook middleware that only sees HTTP envelopes). The
// empty fields are still bumped into the ring buffer so the
// detail endpoint shows *something* for the "webhook" collector.
func (m *Manager) NoteEvent(name, source, bizType, deviceID string, count int64) {
	nowMs := time.Now().UnixMilli()
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range m.collectors {
		if e.col.Name() == name {
			e.noteEvent(nowMs)
			e.appendEvent(EventRecord{
				TsMs:     nowMs,
				Source:   source,
				BizType:  bizType,
				DeviceID: deviceID,
				Count:    count,
			})
			return
		}
	}
}

// RecordError pushes an error string into the named collector's
// recent-errors ring buffer AND sets the snapshot LastError so
// /api/collectors/health shows it on the row at a glance. The
// counter and status are left to the heartbeat ticker — a
// single error from the collect loop should not by itself flip
// the row to "degraded"; that flip happens on the next 5s tick
// if no new event arrives.
func (m *Manager) RecordError(name string, errMsg string) {
	if errMsg == "" {
		return
	}
	nowMs := time.Now().UnixMilli()
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range m.collectors {
		if e.col.Name() == name {
			e.snap.LastError = errMsg
			e.appendError(ErrorRecord{TsMs: nowMs, Err: errMsg})
			return
		}
	}
}

// RecentEvents returns up to n most-recent event records for the
// named collector, oldest first (so the JSON array reads
// chronologically). If n > MaxRecentEvents it is clamped. If the
// collector is unknown, the returned slice is nil.
func (m *Manager) RecentEvents(name string, n int) []EventRecord {
	if n <= 0 {
		return nil
	}
	if n > MaxRecentEvents {
		n = MaxRecentEvents
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, e := range m.collectors {
		if e.col.Name() != name {
			continue
		}
		return tailRecords(e.recentEvents, n)
	}
	return nil
}

// RecentErrors returns up to n most-recent error records for the
// named collector, oldest first. If the collector is unknown,
// the returned slice is nil.
func (m *Manager) RecentErrors(name string, n int) []ErrorRecord {
	if n <= 0 {
		return nil
	}
	if n > MaxRecentErrors {
		n = MaxRecentErrors
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, e := range m.collectors {
		if e.col.Name() != name {
			continue
		}
		return tailRecords(e.recentErrors, n)
	}
	return nil
}

// SnapshotByName returns a copy of the named collector's
// snapshot, or the zero Snapshot and false if no such collector
// is registered. Used by /api/collectors/:name to render the
// summary card alongside the recent-events / recent-errors lists.
func (m *Manager) SnapshotByName(name string) (Snapshot, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, e := range m.collectors {
		if e.col.Name() == name {
			return e.snap, true
		}
	}
	return Snapshot{}, false
}

// appendEvent (lowercase) is the entry's mutator; called while
// holding m.mu. It pushes the record onto the ring buffer and
// trims the oldest entries beyond the cap.
func (e *entry) appendEvent(r EventRecord) {
	e.recentEvents = append(e.recentEvents, r)
	if len(e.recentEvents) > MaxRecentEvents {
		// Keep the most recent MaxRecentEvents. A full slice
		// re-slice is fine here — the buffer is small (≤20)
		// and the call rate is bounded by the collector's
		// event rate, not by a tight loop.
		e.recentEvents = append([]EventRecord(nil), e.recentEvents[len(e.recentEvents)-MaxRecentEvents:]...)
	}
}

// appendError is the entry's mutator for errors. Same cap-trim
// pattern as appendEvent but with the smaller MaxRecentErrors
// cap (5).
func (e *entry) appendError(r ErrorRecord) {
	e.recentErrors = append(e.recentErrors, r)
	if len(e.recentErrors) > MaxRecentErrors {
		e.recentErrors = append([]ErrorRecord(nil), e.recentErrors[len(e.recentErrors)-MaxRecentErrors:]...)
	}
}

// tailRecords returns the last n elements of a slice, oldest
// first. Helper factored out so EventRecord and ErrorRecord
// share the same "oldest first" semantics without each call
// site re-implementing the slice trim.
func tailRecords[T any](buf []T, n int) []T {
	if len(buf) <= n {
		out := make([]T, len(buf))
		copy(out, buf)
		return out
	}
	out := make([]T, n)
	copy(out, buf[len(buf)-n:])
	return out
}
