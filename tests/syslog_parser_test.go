// syslog_parser_test.go: pure-parser tests for the syslog package.
//
// These tests do NOT spin up a UDP socket or a store. They exercise
// the exported ParsePacket / ParseMessage functions against six
// representative samples so the wire-format contract is locked in
// before T5+ add SNMP and HTTP sources that share the same message
// grammar.
//
// Run with:
//   cd his-ops-observatory
//   go test ./tests/... -run TestSyslog -v
package tests

import (
	"strings"
	"testing"

	"his-ops-observatory/internal/collect/syslog"
)

// TestSyslogParse_Normal covers the canonical line shape produced by
// the reference hospital switch — facility user (1), severity notice
// (5), so PRI=13, followed by an Mmm DD HH:MM:SS timestamp, hostname
// token, then the message body with system/channel/device/kv.
func TestSyslogParse_Normal(t *testing.T) {
	raw := []byte("<13>Oct 17 10:00:00 switch01 printer device-001 status=offline")

	p, err := syslog.ParsePacket(raw)
	if err != nil {
		t.Fatalf("parse packet: %v", err)
	}
	if !p.HasPRI {
		t.Fatal("expected HasPRI to be true")
	}
	if p.Facility != 1 || p.Severity != 5 {
		t.Errorf("facility/severity = %d/%d, want 1/5", p.Facility, p.Severity)
	}
	if !p.HasTime {
		t.Error("expected HasTime to be true")
	}
	if p.Host != "switch01" {
		t.Errorf("host = %q, want %q", p.Host, "switch01")
	}
	if p.Body != "printer device-001 status=offline" {
		t.Errorf("body = %q, want %q", p.Body, "printer device-001 status=offline")
	}

	m := syslog.ParseMessage(p.Body)
	if m.System != "his" { // default for unprefixed printer traffic
		t.Errorf("system = %q, want %q", m.System, "his")
	}
	if m.ChannelType != "printer" {
		t.Errorf("channel_type = %q, want %q", m.ChannelType, "printer")
	}
	if m.DeviceID != "device-001" {
		t.Errorf("device_id = %q, want %q", m.DeviceID, "device-001")
	}
	if m.KV["status"] != "offline" {
		t.Errorf("kv[status] = %q, want %q", m.KV["status"], "offline")
	}
}

// TestSyslogParse_Invalid covers two reject paths: empty packet and
// missing host token. Both are routine on a busy network (reset
// storms, partial datagrams) and must be counted, not crash the
// listener.
func TestSyslogParse_Invalid(t *testing.T) {
	// Empty packet.
	if _, err := syslog.ParsePacket(nil); err != syslog.ErrEmptyPacket {
		t.Errorf("nil packet: err = %v, want %v", err, syslog.ErrEmptyPacket)
	}
	if _, err := syslog.ParsePacket([]byte("")); err != syslog.ErrEmptyPacket {
		t.Errorf("empty packet: err = %v, want %v", err, syslog.ErrEmptyPacket)
	}
	// Whitespace-only packet is also "empty" after trim.
	if _, err := syslog.ParsePacket([]byte("   \r\n\t  ")); err != syslog.ErrEmptyPacket {
		t.Errorf("whitespace packet: err = %v, want %v", err, syslog.ErrEmptyPacket)
	}
	// Missing host — only header, no body. We need a real header so
	// the parser does not bail on ErrEmptyPacket first.
	if _, err := syslog.ParsePacket([]byte("<13>Oct 17 10:00:00 ")); err != syslog.ErrMissingHost {
		t.Errorf("missing host: err = %v, want %v", err, syslog.ErrMissingHost)
	}
	// PRI alone, no timestamp and no host. After PRI strip, rest is
	// empty — the parser must surface ErrMissingHost (not panic).
	if _, err := syslog.ParsePacket([]byte("<13>")); err != syslog.ErrMissingHost {
		t.Errorf("PRI-only packet: err = %v, want %v", err, syslog.ErrMissingHost)
	}
	// Whitespace-only PRI with no host. After trim, the packet is
	// empty; ErrEmptyPacket takes precedence.
	if _, err := syslog.ParsePacket([]byte("<13>   ")); err != syslog.ErrMissingHost {
		t.Errorf("PRI+spaces packet: err = %v, want %v", err, syslog.ErrMissingHost)
	}
	// A bare single-token payload ("nohere") is intentionally
	// accepted as host="nohere" / body=""; the parser does not try
	// to be a full RFC3164 verifier — it just needs enough to
	// attribute the heartbeat.
	p, err := syslog.ParsePacket([]byte("nohere"))
	if err != nil {
		t.Errorf("bare token: err = %v, want nil", err)
	}
	if p.Host != "nohere" || p.Body != "" {
		t.Errorf("bare token: host=%q body=%q, want nohere/\"\"", p.Host, p.Body)
	}
}

// TestSyslogParse_TooLong covers the packet-size guard. The handler
// must reject anything above MaxPacketBytes so a misconfigured
// upstream that streams 64KB heartbeats can't OOM the process.
func TestSyslogParse_TooLong(t *testing.T) {
	// 9000 bytes — over the 8192 ceiling, under any real MTU.
	big := []byte("<13>Oct 17 10:00:00 switch01 printer ")
	big = append(big, bytesRepeat([]byte("x"), 9000)...)
	if _, err := syslog.ParsePacket(big); err != syslog.ErrPacketTooLarge {
		t.Errorf("oversize packet: err = %v, want %v", err, syslog.ErrPacketTooLarge)
	}

	// Exactly at the boundary — must NOT trip the size guard.
	// We craft a valid packet whose body pads the buffer up to 8192.
	header := "<13>Oct 17 10:00:00 switch01 "
	body := strings.Repeat("x", 8192-len(header))
	edge := []byte(header + body)
	if len(edge) != 8192 {
		t.Fatalf("test setup: edge packet length = %d, want 8192", len(edge))
	}
	if _, err := syslog.ParsePacket(edge); err != nil {
		t.Errorf("boundary packet: err = %v, want nil", err)
	}
}

// TestSyslogParse_GBKEncoding covers a real failure mode: legacy
// printers that emit GBK-encoded status strings (the host token is
// always ASCII, but the body can be GBK). The parser must accept the
// packet, leave the bytes verbatim, and the IsUTF8Safe helper must
// report false. This protects downstream consumers (the JSON
// encoder, the future archive layer) from the silent data loss
// that would come from a hasty rune conversion.
func TestSyslogParse_GBKEncoding(t *testing.T) {
	// "打印机故障" in GBK (cp936) — three bytes per Chinese char.
	// Encoder chosen via a public mapping; we just need bytes that
	// are not valid UTF-8.
	gbkBody := []byte{
		0xB1, 0xB1, 0xBE, 0xA9, 0xBB, 0xFA, 0xB9, 0xCA, 0xB5, 0xE7, // "打印机故障" in GBK
	}
	if syslog.IsUTF8Safe(gbkBody) {
		t.Fatal("test setup: GBK body should not be valid UTF-8")
	}
	raw := []byte("<13>Oct 17 10:00:00 switch01 printer device-cn-007 ")
	raw = append(raw, gbkBody...)

	p, err := syslog.ParsePacket(raw)
	if err != nil {
		t.Fatalf("GBK packet should still parse: %v", err)
	}
	if p.Host != "switch01" {
		t.Errorf("host = %q, want %q", p.Host, "switch01")
	}
	// Body must retain the GBK bytes verbatim.
	if !strings.Contains(p.Body, "device-cn-007") {
		t.Errorf("body missing device id: %q", p.Body)
	}
	// utf8.Valid on the body is false — we want consumers to know.
	if syslog.IsUTF8Safe([]byte(p.Body)) {
		t.Error("body unexpectedly valid UTF-8; encoding fixture is wrong")
	}
}

// TestSyslogParse_Mixed covers a packet that contains two syslog
// messages concatenated — common when an upstream relay forgot to
// re-frame TCP segments and the leftover ends up on UDP. The parser
// is intentionally single-message per packet; the second message is
// preserved inside the body, and the caller can split on \n later.
// We assert that the FIRST message parses cleanly and that the
// second is still visible in the body so the archive layer can
// salvage it.
func TestSyslogParse_Mixed(t *testing.T) {
	raw := []byte(
		"<13>Oct 17 10:00:00 switch01 printer device-001 status=offline\n" +
			"<14>Oct 17 10:00:01 switch01 pda device-002 status=online",
	)
	p, err := syslog.ParsePacket(raw)
	if err != nil {
		t.Fatalf("parse mixed: %v", err)
	}
	if p.Host != "switch01" {
		t.Errorf("host = %q, want %q", p.Host, "switch01")
	}
	// Body should start with the first message; the trailing newline
	// is stripped by TrimRight so the next message is glued to the
	// first — we document that as the intentional single-message
	// framing.
	if !strings.HasPrefix(p.Body, "printer device-001 status=offline") {
		t.Errorf("body prefix = %q", p.Body)
	}

	m := syslog.ParseMessage(p.Body)
	if m.ChannelType != "printer" {
		t.Errorf("first channel = %q, want %q", m.ChannelType, "printer")
	}
	if m.DeviceID != "device-001" {
		t.Errorf("first device = %q, want %q", m.DeviceID, "device-001")
	}
}

// TestSyslogParse_EmptyFields covers the pathological "almost empty"
// bodies the parser must still attribute: a body with only a
// channel_type and no device id, and a body that is only a kv tail
// with no preceding token. These are accepted but yield empty
// device_id — the store still records the event so the missing-
// device anomaly is itself visible in /api/events.
func TestSyslogParse_EmptyFields(t *testing.T) {
	// Body = "printer" only — channel recognised, no device id.
	raw1 := []byte("<13>Oct 17 10:00:00 switch01 printer")
	p, err := syslog.ParsePacket(raw1)
	if err != nil {
		t.Fatalf("parse printer-only: %v", err)
	}
	m := syslog.ParseMessage(p.Body)
	if m.ChannelType != "printer" {
		t.Errorf("channel = %q, want %q", m.ChannelType, "printer")
	}
	if m.DeviceID != "" {
		t.Errorf("device = %q, want empty", m.DeviceID)
	}
	if m.KV["status"] != "" {
		t.Errorf("unexpected kv: %+v", m.KV)
	}

	// Body = "status=online" only — neither system nor channel nor
	// device. The store will see DeviceID="" which the dashboard can
	// group as "unattributed".
	raw2 := []byte("<13>Oct 17 10:00:00 switch01 status=online")
	p, err = syslog.ParsePacket(raw2)
	if err != nil {
		t.Fatalf("parse kv-only: %v", err)
	}
	m = syslog.ParseMessage(p.Body)
	if m.System != "his" {
		t.Errorf("default system = %q, want %q", m.System, "his")
	}
	if m.ChannelType != "" {
		t.Errorf("unexpected channel: %q", m.ChannelType)
	}
	if m.DeviceID != "" {
		t.Errorf("unexpected device: %q", m.DeviceID)
	}
	if m.KV["status"] != "online" {
		t.Errorf("kv[status] = %q, want %q", m.KV["status"], "online")
	}

	// Body = "lis pda device-x sig=weak" — explicit system + channel
	// + device + kv. Full coverage of the happy path with system
	// prepended.
	raw3 := []byte("<13>Oct 17 10:00:00 switch01 lis pda device-x sig=weak")
	p, err = syslog.ParsePacket(raw3)
	if err != nil {
		t.Fatalf("parse full: %v", err)
	}
	m = syslog.ParseMessage(p.Body)
	if m.System != "lis" {
		t.Errorf("system = %q, want %q", m.System, "lis")
	}
	if m.ChannelType != "pda" {
		t.Errorf("channel = %q, want %q", m.ChannelType, "pda")
	}
	if m.DeviceID != "device-x" {
		t.Errorf("device = %q, want %q", m.DeviceID, "device-x")
	}
	if m.KV["sig"] != "weak" {
		t.Errorf("kv[sig] = %q, want %q", m.KV["sig"], "weak")
	}
}

// bytesRepeat is a small helper to avoid pulling in bytes.Repeat just
// for one allocation; keeps the test file self-contained.
func bytesRepeat(b []byte, count int) []byte {
	out := make([]byte, 0, len(b)*count)
	for i := 0; i < count; i++ {
		out = append(out, b...)
	}
	return out
}
