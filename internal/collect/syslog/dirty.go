// Package syslog — dirty.go: real-data forms that don't fit the
// canonical RFC3164 wire format.
//
// Scope (T19):
//   - Six representative "dirty" inputs the canonical ParsePacket
//     either rejects (silent) or, worse, accepts but mangles:
//       1. GBK-encoded host token (valid GBK, invalid UTF-8)
//       2. UTF-8 with leading BOM (EF BB BF)
//       3. Overlong body (>= 4 KiB) — truncate to 2 KiB
//       4. Empty host / empty body — count + audit but no Store write
//       5. Control characters (0x00..0x08) — reject
//       6. Misaligned header (no PRI, no TIMESTAMP, just body)
//   - All of them are exposed as DirtyParser functions so the test
//     suite can exercise each path without standing up a UDP socket.
//   - The function returns a DirtyOutcome so the caller can decide
//     what to do (write / truncate / reject) without re-implementing
//     the classification.
//
// Audit integration:
//   - Every dirty outcome that ends in "drop" or "truncate" emits an
//     audit line via the package-level audit.Audit shortcut. The
//     action is the dirty form (parse-gbk / parse-bom / ...), the
//     target is "syslog", the result is "fail" for rejects and
//     "warn" for truncations. This keeps the on-call dashboard's
//     grep vocabulary closed.
package syslog

import (
	"strings"
	"unicode/utf8"

	"his-ops-observatory/internal/audit"
)

// MaxRawTextBytes is the cap applied to the raw_text field. Anything
// larger is truncated and tagged with a marker. 2 KiB is enough for
// the dashboard's recent-events pane to keep a few hundred rows in
// memory without bloating the SQLite row size.
const MaxRawTextBytes = 2 * 1024

// DirtyAction is the verdict the parser returns for a single dirty
// packet. It maps 1:1 to a downstream branch in the UDP listener.
type DirtyAction int

const (
	// ActionWrite: the packet was repaired (e.g. BOM stripped) and is
	// safe to write to Store. Raw is the cleaned body.
	ActionWrite DirtyAction = iota
	// ActionTruncate: the body is valid but overlong; Raw is the
	// truncated slice (capped at MaxRawTextBytes) with a marker.
	ActionTruncate
	// ActionReject: the packet is unsafe (control chars / wrong
	// encoding). Raw is empty. The caller must NOT write to Store.
	ActionReject
	// ActionDropEmpty: the packet had no usable content. The caller
	// must NOT write to Store. The action still emits an audit line
	// so empty streams are visible on the dashboard.
	ActionDropEmpty
)

// String renders the action for log/audit readability. The lower-case
// snake_case form is what shows up in the `action` audit field.
func (a DirtyAction) String() string {
	switch a {
	case ActionWrite:
		return "write"
	case ActionTruncate:
		return "truncate"
	case ActionReject:
		return "reject"
	case ActionDropEmpty:
		return "drop_empty"
	default:
		return "unknown"
	}
}

// DirtyOutcome is the typed result of a dirty-form parse. The
// caller (typically the UDP server) maps Action + Form into the
// store.Event it eventually writes.
type DirtyOutcome struct {
	Action DirtyAction
	Form   string // "gbk" | "bom" | "overlong" | "empty" | "ctrl" | "misaligned"
	Raw    string // cleaned / truncated body; "" for reject/drop
	Reason string // one-line human description (audit detail)
}

// HasControlChars reports whether the byte slice contains any C0
// control byte (0x00..0x08 / 0x0B / 0x0C / 0x0E..0x1F). We do not
// treat 0x09 (tab), 0x0A (LF), or 0x0D (CR) as control here because
// they are common in legitimate syslog lines.
//
// Exposed so tests can probe individual cases without re-coding the
// loop.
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

// StripBOM removes a leading UTF-8 byte-order-mark (EF BB BF) if
// present. Returns the cleaned slice and a boolean indicating
// whether a BOM was actually present.
func StripBOM(b []byte) ([]byte, bool) {
	if len(b) >= 3 && b[0] == 0xEF && b[1] == 0xBB && b[2] == 0xBF {
		return b[3:], true
	}
	return b, false
}

// TruncateRaw caps the raw body at MaxRawTextBytes. A marker is
// appended so an operator can see "this was clipped". The marker is
// ASCII so the column stays valid UTF-8 even when the body wasn't.
func TruncateRaw(s string) string {
	if len(s) <= MaxRawTextBytes {
		return s
	}
	return s[:MaxRawTextBytes] + "...[truncated@2KB]"
}

// ParseDirtyPacket is the umbrella entry point the UDP server calls
// for every packet that the canonical ParsePacket either rejects or
// that comes in a non-canonical shape. The function:
//
//  1. If the packet is empty / whitespace-only → ActionDropEmpty.
//  2. Strips a leading UTF-8 BOM (audit "parse-bom" if found).
//  3. Rejects packets with C0 control bytes (audit "parse-ctrl").
//  4. Detects non-UTF-8 bytes that look like GBK (audit "parse-gbk").
//  5. Detects a missing PRI (audit "parse-misaligned").
//  6. Truncates bodies longer than MaxRawTextBytes (audit "parse-overlong").
//
// The audit.Audit call is best-effort and never returns an error;
// business callers do not need to handle the I/O path.
func ParseDirtyPacket(raw []byte) DirtyOutcome {
	if len(raw) == 0 {
		return emitEmpty(raw, "zero-length packet")
	}
	trimmed := strings.TrimRight(string(raw), "\r\n\t ")
	if trimmed == "" {
		return emitEmpty(raw, "whitespace-only packet")
	}

	// 1) Control-character sweep — this is the cheapest reject and
	//    must happen before the BOM strip, because a packet could
	//    legitimately be UTF-8-with-BOM *and* contain a stray NUL.
	if HasControlChars(raw) {
		out := DirtyOutcome{
			Action: ActionReject,
			Form:   "ctrl",
			Reason: "control character in raw bytes (0x00-0x08 / 0x0B-0x0C / 0x0E-0x1F)",
		}
		audit.Audit("syslog-dirty", "parse-ctrl", "syslog", "fail",
			map[string]any{"reason": out.Reason, "size": len(raw)})
		return out
	}

	// 2) BOM strip. Audit only when a BOM was actually present so
	//    normal traffic doesn't pollute the log.
	if cleaned, hadBOM := StripBOM(raw); hadBOM {
		audit.Audit("syslog-dirty", "parse-bom", "syslog", "ok",
			map[string]any{"size": len(raw)})
		raw = cleaned
	}

	// 3) GBK detection. We don't try to transcode — the audit trail
	//    is the only thing that benefits from conversion, and the
	//    SQLite TEXT column happily holds UTF-8-invalid bytes. We
	//    just count and label.
	if !utf8.Valid(raw) {
		// utf8.Valid says "no", so the bytes are non-UTF-8. In a
		// hospital network the most likely encoding for a host
		// token is GBK (Chinese mainline switches + printers
		// sometimes have hostname strings in the operator's locale).
		out := DirtyOutcome{
			Action: ActionReject,
			Form:   "gbk",
			Reason: "non-UTF-8 bytes (likely GBK-encoded host token)",
		}
		audit.Audit("syslog-dirty", "parse-gbk", "syslog", "fail",
			map[string]any{"reason": out.Reason, "size": len(raw)})
		return out
	}

	// 4) Misaligned header: a packet that has no PRI (<NN>) at the
	//    start AND no Mmm DD HH:MM:SS timestamp. We allow both to
	//    be missing individually (ParsePacket tolerates it), but
	//    the combination is a strong "relay ate the header" signal.
	//    We treat the body itself as the raw text and tag it.
	noPRI := !strings.HasPrefix(string(raw), "<")
	noTime := !hasTimePrefix(raw)
	if noPRI && noTime {
		// Body is whatever came in; if it exceeds the cap, truncate.
		truncated := TruncateRaw(string(raw))
		out := DirtyOutcome{
			Action: ActionTruncate,
			Form:   "misaligned",
			Raw:    truncated,
			Reason: "missing both PRI and TIMESTAMP (header misalignment)",
		}
		audit.Audit("syslog-dirty", "parse-misaligned", "syslog", "warn",
			map[string]any{"size": len(raw), "stored": len(truncated)})
		// If the body is short enough we actually want to write it
		// (with the misalignment label), not just truncate. Bump
		// the action accordingly.
		if len(raw) <= MaxRawTextBytes {
			out.Action = ActionWrite
		}
		return out
	}

	// 5) Length cap. Anything larger than MaxRawTextBytes is
	//    truncated and tagged.
	body := string(raw)
	if len(body) > MaxRawTextBytes {
		truncated := TruncateRaw(body)
		audit.Audit("syslog-dirty", "parse-overlong", "syslog", "warn",
			map[string]any{"size": len(body), "stored": len(truncated)})
		return DirtyOutcome{
			Action: ActionTruncate,
			Form:   "overlong",
			Raw:    truncated,
			Reason: "raw body exceeds 2KiB, truncated",
		}
	}

	// 6) Empty host/empty body: canonical ParsePacket already
	//    returns ErrMissingHost in this case. We don't override that
	//    path here — the listener emits a stats counter and we're
	//    done. But if the packet reached this function with only
	//    whitespace we drop it.
	if strings.TrimSpace(body) == "" {
		return emitEmpty(raw, "body whitespace after trim")
	}

	return DirtyOutcome{
		Action: ActionWrite,
		Form:   "clean",
		Raw:    body,
		Reason: "ok",
	}
}

// emitEmpty is the shared empty-packet path. It always audits so an
// operator can see "syslog is receiving noise" on the dashboard.
func emitEmpty(raw []byte, reason string) DirtyOutcome {
	audit.Audit("syslog-dirty", "parse-empty", "syslog", "fail",
		map[string]any{"reason": reason, "size": len(raw)})
	return DirtyOutcome{
		Action: ActionDropEmpty,
		Form:   "empty",
		Reason: reason,
	}
}

// hasTimePrefix returns true if the packet starts with the canonical
// RFC3164 TIMESTAMP shape (3-letter month + space + 2-digit day +
// space + HH:MM:SS). It deliberately duplicates the same shape check
// ParsePacket performs — the two are independent so a future
// canonical-parser change doesn't silently flip dirty behavior.
func hasTimePrefix(b []byte) bool {
	if len(b) < 15 {
		return false
	}
	mon := string(b[:3])
	if _, ok := KnownMonths[mon]; !ok {
		return false
	}
	if b[3] != ' ' || b[6] != ' ' || b[9] != ':' || b[12] != ':' {
		return false
	}
	for _, i := range []int{4, 5, 7, 8, 10, 11, 13, 14} {
		if b[i] < '0' || b[i] > '9' {
			return false
		}
	}
	return true
}
