// Package syslog implements the RFC3164 (BSD) syslog UDP collector.
//
// Scope (T4):
//   - Single UDP listener on a configurable address (default :1514).
//   - Parse the simplified RFC3164 wire format: <PRI>TIMESTAMP HOST MSG.
//   - Map the message body to a (system, channel_type, device_id) tuple
//     using a small, fixed vocabulary aligned to HIS subsystems and the
//     physical device families that surface heartbeats through the
//     network operations channel.
//   - Reject malformed packets silently (counter exposed via Stats).
//   - Token-bucket rate limiter (default 1000/s, burst 2000) to keep a
//     misconfigured upstream device from saturating the store.
//
// The parser is exported as standalone functions so it can be unit
// tested without standing up a real socket. The server wires it into
// the packet loop and the shared store.
package syslog

import (
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// KnownSystems is the closed set of HIS subsystems we attribute syslog
// heartbeats to. Anything outside the set falls back to "his".
//
// The set is intentionally small and stable — adding a new system here
// is the only way the dashboard can recognize it; ad-hoc values are
// rejected to prevent metric fragmentation.
var KnownSystems = map[string]struct{}{
	"his":       {},
	"lis":       {},
	"pacs":      {},
	"emr":       {},
	"insurance": {},
	"settle":    {},
}

// KnownChannelTypes is the closed set of physical device families whose
// heartbeats flow through this channel. Same stability rule as above.
var KnownChannelTypes = map[string]struct{}{
	"printer": {},
	"pda":     {},
	"kiosk":   {},
}

// KnownMonths is the RFC3164 timestamp month abbreviation table.
// Used to recognise the TIMESTAMP field and skip past it; we don't
// convert it to time.Time here because the host clock is authoritative
// for ordering — a mis-set switch clock is exactly the kind of
// anomaly we want to surface, not silently normalise.
var KnownMonths = map[string]struct{}{
	"Jan": {}, "Feb": {}, "Mar": {}, "Apr": {}, "May": {}, "Jun": {},
	"Jul": {}, "Aug": {}, "Sep": {}, "Oct": {}, "Nov": {}, "Dec": {},
}

// MaxPacketBytes caps the size of a single UDP datagram we accept.
// The theoretical UDP limit is 65507 bytes; we lower this to 8192
// because real syslog traffic is small, and a 64KB packet is almost
// always an attack or a misconfigured device.
const MaxPacketBytes = 8192

// Packet is the parsed result of a single syslog datagram.
//
// Host is the hostname token in the RFC3164 header. Body is the
// message text after HOST; callers feed it to ParseMessage to extract
// the structured fields.
type Packet struct {
	Facility  int    // facility = pri / 8
	Severity  int    // severity = pri % 8
	Host      string // hostname token, may be ""
	Body      string // message text after HOST (or the full packet if no HOST)
	Timestamp time.Time
	HasPRI    bool
	HasTime   bool
}

// ErrEmptyPacket is returned for zero-length payloads.
var ErrEmptyPacket = errors.New("syslog: empty packet")

// ErrPacketTooLarge is returned for datagrams above MaxPacketBytes.
var ErrPacketTooLarge = errors.New("syslog: packet too large")

// ErrMissingHost is returned when the message body has no hostname
// token (we cannot attribute the heartbeat to a device without one).
var ErrMissingHost = errors.New("syslog: missing host token")

// ParsePacket decodes a single RFC3164 syslog packet. It is permissive
// in what it accepts (missing PRI / timestamp are tolerated) but strict
// in the host token, which is mandatory for our attribution model.
//
// Returned errors are the three sentinel values above; the caller maps
// them to Stats counters and discards the packet.
func ParsePacket(raw []byte) (Packet, error) {
	if len(raw) == 0 {
		return Packet{}, ErrEmptyPacket
	}
	if len(raw) > MaxPacketBytes {
		return Packet{}, ErrPacketTooLarge
	}

	// RFC3164 wire format is ASCII; some old devices send GBK / latin1.
	// We don't try to convert — we treat the bytes as opaque text. If
	// the result is not valid UTF-8, downstream JSON will see escaped
	// runes (or the database column will hold the raw bytes). Both are
	// acceptable: a) this is a heartbeat channel, not a clinical feed,
	// b) preserving bytes verbatim keeps the audit trail trustworthy.
	work := strings.TrimRight(string(raw), "\r\n\t ")
	if work == "" {
		return Packet{}, ErrEmptyPacket
	}

	var p Packet
	rest := work

	// Optional <PRI> at the very start.
	if strings.HasPrefix(rest, "<") {
		end := strings.IndexByte(rest, '>')
		if end > 1 && end <= 5 {
			if n, err := strconv.Atoi(rest[1:end]); err == nil && n >= 0 && n <= 191 {
				p.Facility = n / 8
				p.Severity = n % 8
				p.HasPRI = true
				rest = strings.TrimLeft(rest[end+1:], " ")
			}
		}
	}

	// Optional TIMESTAMP: "Mmm DD HH:MM:SS" (15 chars at fixed offsets).
	// Layout (0-indexed):
	//   0-2  Mon (Jan..Dec)
	//   3    ' '
	//   4-5  DD
	//   6    ' '
	//   7-8  HH
	//   9    ':'
	//   10-11 MM
	//   12   ':'
	//   13-14 SS
	if len(rest) >= 15 {
		mon := rest[:3]
		if _, ok := KnownMonths[mon]; ok {
			if rest[3] == ' ' && rest[6] == ' ' &&
				rest[9] == ':' && rest[12] == ':' &&
				isDigit(rest[4]) && isDigit(rest[5]) &&
				isDigit(rest[7]) && isDigit(rest[8]) &&
				isDigit(rest[10]) && isDigit(rest[11]) &&
				isDigit(rest[13]) && isDigit(rest[14]) {
				p.HasTime = true
				// We deliberately do NOT parse a Go time.Time here —
				// see the rationale in the KnownMonths doc comment.
				// p.Timestamp is left as the zero value; collectors
				// stamp the store with the receive wall clock.
				rest = rest[15:]
				if i := strings.IndexByte(rest, ' '); i >= 0 {
					rest = rest[i+1:]
				} else {
					rest = ""
				}
			}
		}
	}

	// Host token: one whitespace-delimited word.
	if rest == "" {
		return Packet{}, ErrMissingHost
	}
	host := rest
	if i := strings.IndexAny(rest, " \t"); i >= 0 {
		host = rest[:i]
		rest = strings.TrimLeft(rest[i+1:], " ")
	} else {
		rest = ""
	}
	if host == "" {
		return Packet{}, ErrMissingHost
	}
	p.Host = host
	p.Body = rest

	return p, nil
}

// ParsedMessage is the structured extraction of a syslog message body.
// It is what gets written into store.Event.
type ParsedMessage struct {
	System      string            // his | lis | pacs | emr | insurance | settle
	ChannelType string            // printer | pda | kiosk ("" if unknown)
	DeviceID    string            // free-form, may be empty
	KV          map[string]string // key=value tail (status=offline, ...)
}

// ParseMessage turns the body token stream into a structured record.
//
// The body grammar is intentionally loose:
//
//	[SYSTEM] CHANNEL_TYPE DEVICE_ID [key=value ...]
//
// SYSTEM is optional and defaults to "his" — most printer/PDA/kiosk
// heartbeats come from HIS-attached devices in a typical Chinese
// tertiary hospital. CHANNEL_TYPE is the second token if it matches
// the closed set; otherwise the first non-key=value token after the
// optional system becomes the device id. The KV tail is collected
// without further interpretation so future tasks can index it.
func ParseMessage(body string) ParsedMessage {
	out := ParsedMessage{System: "his", KV: map[string]string{}}
	body = strings.TrimSpace(body)
	if body == "" {
		return out
	}

	tokens := strings.Fields(body)
	if len(tokens) == 0 {
		return out
	}

	idx := 0

	// Optional system token.
	if _, ok := KnownSystems[tokens[idx]]; ok {
		out.System = tokens[idx]
		idx++
	}

	// Optional channel_type token.
	if idx < len(tokens) {
		if _, ok := KnownChannelTypes[tokens[idx]]; ok {
			out.ChannelType = tokens[idx]
			idx++
		}
	}

	// Walk remaining tokens. The first non-key=value token is the
	// device id; any following key=value pairs go into KV. We do
	// NOT stop at the device id — a heartbeat like
	//   "printer device-001 status=offline"
	// must keep the trailing kv tail so the dashboard can surface it
	// alongside the device.
	for idx < len(tokens) {
		tok := tokens[idx]
		if eq := strings.IndexByte(tok, '='); eq > 0 {
			k := tok[:eq]
			v := tok[eq+1:]
			out.KV[k] = v
		} else if out.DeviceID == "" {
			out.DeviceID = tok
		}
		// Tokens after the device id that are not key=value are
		// dropped silently (defensive — typical heartbeats don't
		// emit them, but a misconfigured relay might).
		idx++
	}

	return out
}

// RenderKVTail formats the KV map back into a short log-friendly string
// for the store Event.Raw field. Empty when the map is empty.
func (p ParsedMessage) RenderKVTail() string {
	if len(p.KV) == 0 {
		return ""
	}
	parts := make([]string, 0, len(p.KV))
	for k, v := range p.KV {
		parts = append(parts, k+"="+v)
	}
	return strings.Join(parts, " ")
}

// IsUTF8Safe reports whether the raw bytes are valid UTF-8. The store
// writes the packet verbatim; the dashboard may want to know whether
// to apply a GBK fallback. Kept here so test cases can check both
// branches without re-implementing utf8.Valid.
func IsUTF8Safe(raw []byte) bool {
	return utf8.Valid(raw)
}

// isDigit is the inlined ASCII digit check used by the timestamp
// shape detector. Keeping it local avoids pulling in unicode.IsDigit
// for one hot-path check.
func isDigit(b byte) bool { return b >= '0' && b <= '9' }
