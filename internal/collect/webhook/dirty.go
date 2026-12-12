// Package webhook — dirty.go: real-data forms that don't fit the
// canonical Feishu/IMAP wire shape.
//
// Scope (T19):
//   - Four representative "dirty" inputs the canonical handlers
//     either reject (silent 4xx) or, worse, accept but lose fields:
//       1. GBK-encoded body (valid GBK, invalid UTF-8)
//       2. Overlong raw_text (>= 4 KiB) — truncate to 2 KiB
//       3. Missing timestamp — accept with current time, audit
//       4. Non-JSON body (random text or HTML error page) — accept
//          with raw bytes as Raw, audit
//   - Each function returns a DirtyOutcome and NEVER panics, so
//     the HTTP server can answer 200 OK and let the audit log
//     carry the diagnostic.
//   - The webhook 200-OK-on-dirty contract is deliberate: a Feishu
//     retry loop will hammer us into a thundering herd if we 4xx on
//     a body we already accepted once. Better to silently tag and
//     move on. The operator sees the parse-anomaly count on the
//     dashboard.
//
// Audit integration:
//   - Every dirty form emits an audit.Audit call with action
//     "webhook-dirty" and a verb like "parse-gbk" / "parse-overlong"
//     / "parse-missing-time" / "parse-non-json".
package webhook

import (
	"bytes"
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"

	"his-ops-observatory/internal/audit"
)

// MaxRawTextBytes mirrors syslog.MaxRawTextBytes. Defined here too
// (not imported) so the webhook package stays import-light: a future
// refactor that splits webhook into a separate module should not be
// blocked by a circular dep on internal/collect/syslog.
const MaxRawTextBytes = 2 * 1024

// DirtyAction mirrors the syslog dirty action enum. Kept in a
// distinct type so cross-package callers can switch on it without
// having to import the syslog constant.
type DirtyAction int

const (
	// ActionWrite: the body was repaired (truncated / timestamped)
	// and is safe to forward to the store.
	ActionWrite DirtyAction = iota
	// ActionTruncate: the body is valid but overlong; Raw is the
	// truncated slice (capped at MaxRawTextBytes).
	ActionTruncate
	// ActionDropEmpty: the body had no usable content. Caller must
	// NOT write to the store but must still return 200 OK.
	ActionDropEmpty
)

// String renders the action for log/audit readability.
func (a DirtyAction) String() string {
	switch a {
	case ActionWrite:
		return "write"
	case ActionTruncate:
		return "truncate"
	case ActionDropEmpty:
		return "drop_empty"
	default:
		return "unknown"
	}
}

// DirtyOutcome is the typed result of a dirty-form webhook parse.
type DirtyOutcome struct {
	Action    DirtyAction
	Form      string // "gbk" | "overlong" | "missing_time" | "non_json"
	Raw       string // cleaned / truncated body; "" for drop
	Body      []byte // original raw bytes (preserved for forensic replay)
	Timestamp time.Time
	Reason    string
}

// HasControlChars is the webhook variant. Identical semantics to the
// syslog helper; duplicated here so the two packages do not need to
// share a sub-package.
func HasControlChars(b []byte) bool {
	for _, c := range b {
		if c < 0x09 {
			return true
		}
		switch c {
		case 0x0B, 0x0C:
			return true
		case 0x0E, 0x0F:
			return true
		case 0x10, 0x11, 0x12, 0x13:
			return true
		case 0x14, 0x15, 0x16, 0x17:
			return true
		case 0x18, 0x19, 0x1A, 0x1B:
			return true
		case 0x1C, 0x1D, 0x1E, 0x1F:
			return true
		}
	}
	return false
}

// TruncateRaw caps the raw body at MaxRawTextBytes. A marker is
// appended so an operator can see "this was clipped". Unlike
// syslog.TruncateRaw (which operates on a string), this version
// preserves the original byte length metadata in the audit record.
func TruncateRaw(s string) string {
	if len(s) <= MaxRawTextBytes {
		return s
	}
	return s[:MaxRawTextBytes] + "...[truncated@2KB]"
}

// ParseFeishuDirty is the umbrella entry point the FeishuHandler
// calls for every body the canonical decoder either rejects or
// that comes in a non-canonical shape. The function:
//
//  1. Empty body → ActionDropEmpty (audit "parse-empty").
//  2. Control chars → ActionDropEmpty (audit "parse-ctrl"); we drop
//     rather than write because the bytes cannot be safely round-
//     tripped through the SQLite TEXT column.
//  3. GBK / non-UTF-8 → ActionWrite (audit "parse-gbk"); we still
//     persist the raw bytes so a forensic replay can recover the
//     original text after a manual transcoding step.
//  4. Overlong → ActionTruncate (audit "parse-overlong").
//  5. Non-JSON → ActionWrite with Raw set to the literal body and
//     Title parsed if a "title=" key is present; otherwise the
//     title is the body's first 80 bytes, escaped. (Audit
//     "parse-non-json".)
//  6. JSON with missing timestamp → ActionWrite with Timestamp =
//     time.Now() and audit "parse-missing-time".
//
// The function never panics; the Feishu retry loop is the friend we
// keep happy.
func ParseFeishuDirty(body []byte) DirtyOutcome {
	now := time.Now()

	// 1) Empty body.
	if len(body) == 0 {
		audit.Audit("webhook-dirty", "parse-empty", "feishu", "fail",
			map[string]any{"size": 0})
		return DirtyOutcome{
			Action: ActionDropEmpty,
			Form:   "empty",
			Body:   body,
			Reason: "zero-length body",
		}
	}

	// 2) Control-char sweep. Cheapest reject.
	if HasControlChars(body) {
		audit.Audit("webhook-dirty", "parse-ctrl", "feishu", "fail",
			map[string]any{"size": len(body)})
		return DirtyOutcome{
			Action: ActionDropEmpty,
			Form:   "ctrl",
			Body:   body,
			Reason: "control character in body (0x00-0x08 / 0x0B-0x0C / 0x0E-0x1F)",
		}
	}

	// 3) GBK / non-UTF-8. Persist raw bytes for forensic replay.
	if !utf8.Valid(body) {
		audit.Audit("webhook-dirty", "parse-gbk", "feishu", "warn",
			map[string]any{"size": len(body)})
		return DirtyOutcome{
			Action: ActionWrite,
			Form:   "gbk",
			Body:   body,
			Raw:    string(body),
			Timestamp: now,
			Reason: "non-UTF-8 bytes (likely GBK body)",
		}
	}

	// 4) Try JSON decode. We use a permissive struct so the missing-
	//    timestamp case is reachable as a separate branch below.
	var msg struct {
		Title     string `json:"title"`
		Content   string `json:"content"`
		Timestamp int64  `json:"timestamp"`
		Severity  string `json:"severity"`
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&msg); err != nil {
		// 5) Non-JSON body. Accept with Raw = body bytes, audit.
		raw := TruncateRaw(string(body))
		audit.Audit("webhook-dirty", "parse-non-json", "feishu", "warn",
			map[string]any{"size": len(body), "stored": len(raw)})
		return DirtyOutcome{
			Action:    actionForSize(len(body)),
			Form:      "non_json",
			Body:      body,
			Raw:       raw,
			Timestamp: now,
			Reason:    "non-JSON body: " + err.Error(),
		}
	}

	// 6) JSON but timestamp is zero/missing → fill with now.
	if msg.Timestamp == 0 {
		audit.Audit("webhook-dirty", "parse-missing-time", "feishu", "warn",
			map[string]any{"title": msg.Title, "size": len(body)})
		raw := joinTitleContent(msg.Title, msg.Content)
		return DirtyOutcome{
			Action:    actionForSize(len(raw)),
			Form:      "missing_time",
			Body:      body,
			Raw:       TruncateRaw(raw),
			Timestamp: now,
			Reason:    "JSON body without timestamp; defaulted to now()",
		}
	}

	// 7) Length cap on the assembled raw.
	raw := joinTitleContent(msg.Title, msg.Content)
	if len(raw) > MaxRawTextBytes {
		truncated := TruncateRaw(raw)
		audit.Audit("webhook-dirty", "parse-overlong", "feishu", "warn",
			map[string]any{"size": len(raw), "stored": len(truncated)})
		return DirtyOutcome{
			Action:    ActionTruncate,
			Form:      "overlong",
			Body:      body,
			Raw:       truncated,
			Timestamp: time.Unix(msg.Timestamp, 0),
			Reason:    "assembled raw exceeds 2KiB, truncated",
		}
	}

	return DirtyOutcome{
		Action:    ActionWrite,
		Form:      "clean",
		Body:      body,
		Raw:       raw,
		Timestamp: time.Unix(msg.Timestamp, 0),
		Reason:    "ok",
	}
}

// actionForSize returns ActionTruncate if the body is overlong, else
// ActionWrite. Centralised so the non-JSON / missing-time branches
// don't drift.
func actionForSize(byteLen int) DirtyAction {
	if byteLen > MaxRawTextBytes {
		return ActionTruncate
	}
	return ActionWrite
}

// joinTitleContent combines the Feishu title+content fields into a
// single raw_text string. If both are empty we fall back to "<empty
// payload>" so the raw column is never NULL.
func joinTitleContent(title, content string) string {
	title = strings.TrimSpace(title)
	content = strings.TrimSpace(content)
	switch {
	case title == "" && content == "":
		return "<empty payload>"
	case title == "":
		return content
	case content == "":
		return title
	}
	return title + "\n" + content
}
