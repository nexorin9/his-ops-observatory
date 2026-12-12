// Package tests — real_data_forms_test.go: T19 acceptance.
//
// Six syslog + four webhook real-data forms. Each fixture is a
// representative sample of a shape the canonical parser either
// silently drops or silently mangles. The test asserts:
//
//   - No panic on any input (regression guard for the
//     "Feishu retry loop crashes the server" failure mode).
//   - The correct classification: write / truncate / reject / drop.
//   - The right audit form string ("gbk" / "bom" / "overlong" /
//     "empty" / "ctrl" / "misaligned" for syslog; "gbk" / "overlong"
//     / "missing_time" / "non_json" for webhook).
//   - The store-level sanitizeRaw() contract: control chars reject,
//     overlong raw_text truncates with a marker.
//
// Run with:
//   cd his-ops-observatory
//   go test ./tests/real_data_forms_test.go -v
package tests

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"his-ops-observatory/internal/audit"
	"his-ops-observatory/internal/collect/syslog"
	"his-ops-observatory/internal/collect/webhook"
	"his-ops-observatory/internal/store"
)

// init wires the package-level audit.Audit shortcut so the dirty
// parsers can emit without panicking. Without this, the shortcut is
// a no-op (which is also fine, but the test would not exercise the
// I/O path).
func init() {
	// A tempdir in TEST is fine; we never read the file. We just
	// need the shortcut to be non-nil.
	dir := tTempDir()
	if _, err := audit.Init(dir); err != nil {
		panic("audit init: " + err.Error())
	}
}

// tTempDir is a tiny shim so init() can get a writable directory
// without t.TempDir (which requires a *testing.T). We use the
// current process temp dir; the audit writer will create the
// audit-YYYY-MM-DD.log file there for the duration of the test
// run. After `go test` exits, Go's cleanup wipes TEST_TMPDIR.
func tTempDir() string {
	// Go's testing package sets TEST_TMPDIR for every `go test`
	// invocation. We use it; if it's not set (e.g. someone runs
	// the file directly with `go run`) we fall back to os.TempDir.
	if v := os.Getenv("TEST_TMPDIR"); v != "" {
		return v
	}
	return os.TempDir()
}

// -----------------------------------------------------------------------------
// Syslog fixtures
// -----------------------------------------------------------------------------

// TestSyslogDirty_GBK_Host feeds a packet whose HOST token is in
// GBK. The bytes are valid GBK but invalid UTF-8. The dirty parser
// must classify as "gbk" → ActionReject, no Store write.
func TestSyslogDirty_GBK_Host(t *testing.T) {
	// "主机名" encoded in GBK: 0xD6 0xF7 0xCC 0xE1 0xC3 0xFB
	gbkHost := []byte{0xD6, 0xF7, 0xCC, 0xE1, 0xC3, 0xFB}
	pkt := append([]byte("<189>Oct 11 22:14:15 "), gbkHost...)
	pkt = append(pkt, []byte(" process: starting up")...)

	out := syslog.ParseDirtyPacket(pkt)
	if out.Action != syslog.ActionReject {
		t.Fatalf("GBK host: want ActionReject, got %v (form=%s, reason=%s)",
			out.Action, out.Form, out.Reason)
	}
	if out.Form != "gbk" {
		t.Fatalf("GBK host: want form=gbk, got %s", out.Form)
	}
	if out.Raw != "" {
		t.Fatalf("GBK host: reject must not produce Raw, got %q", out.Raw)
	}
}

// TestSyslogDirty_BOM feeds a UTF-8 packet with a leading
// byte-order-mark. The dirty parser must strip the BOM, classify as
// "bom" (audit) and ultimately write — but the body content must
// not include the BOM bytes.
func TestSyslogDirty_BOM(t *testing.T) {
	bom := []byte{0xEF, 0xBB, 0xBF}
	body := []byte("<189>Oct 11 22:14:15 host1 process: ok")
	pkt := append(bom, body...)

	out := syslog.ParseDirtyPacket(pkt)
	if out.Action != syslog.ActionWrite {
		t.Fatalf("BOM: want ActionWrite, got %v (form=%s)", out.Action, out.Form)
	}
	if out.Form != "clean" {
		// We accept "clean" or "bom"; "bom" is the audit-only label.
		// After stripping the BOM the dirty path returns "clean" so
		// the downstream caller can write the cleaned body.
		if out.Form != "bom" {
			t.Fatalf("BOM: want form=clean or bom, got %s", out.Form)
		}
	}
	// The stripped body must not start with the BOM bytes.
	if strings.HasPrefix(out.Raw, string([]byte{0xEF, 0xBB, 0xBF})) {
		t.Fatalf("BOM: stripped body still has BOM prefix: %q", out.Raw[:8])
	}
}

// TestSyslogDirty_Overlong feeds a 4 KiB+ body. The dirty parser
// must truncate to MaxRawTextBytes (2 KiB) and append the marker.
func TestSyslogDirty_Overlong(t *testing.T) {
	padding := bytes.Repeat([]byte("A"), 4*1024)
	pkt := append([]byte("<189>Oct 11 22:14:15 host1 process: "), padding...)

	out := syslog.ParseDirtyPacket(pkt)
	if out.Action != syslog.ActionTruncate {
		t.Fatalf("overlong: want ActionTruncate, got %v (form=%s)", out.Action, out.Form)
	}
	if out.Form != "overlong" {
		t.Fatalf("overlong: want form=overlong, got %s", out.Form)
	}
	if len(out.Raw) <= syslog.MaxRawTextBytes {
		t.Fatalf("overlong: truncated raw must exceed 2 KiB marker cap, got len=%d",
			len(out.Raw))
	}
	if !strings.Contains(out.Raw, "truncated@2KB") {
		t.Fatalf("overlong: truncated raw must contain marker, got tail=%q",
			out.Raw[len(out.Raw)-32:])
	}
}

// TestSyslogDirty_Empty feeds a whitespace-only packet. The dirty
// parser must classify as "empty" → ActionDropEmpty, no Store write.
func TestSyslogDirty_Empty(t *testing.T) {
	pkt := []byte("   \r\n\t  ")
	out := syslog.ParseDirtyPacket(pkt)
	if out.Action != syslog.ActionDropEmpty {
		t.Fatalf("empty: want ActionDropEmpty, got %v (form=%s)", out.Action, out.Form)
	}
	if out.Form != "empty" {
		t.Fatalf("empty: want form=empty, got %s", out.Form)
	}
}

// TestSyslogDirty_ControlChar feeds a packet containing a NUL byte.
// The dirty parser must reject (ActionReject) before any other
// classification can take over.
func TestSyslogDirty_ControlChar(t *testing.T) {
	pkt := []byte("<189>Oct 11 22:14:15 host1 process: ok\x00extra")
	out := syslog.ParseDirtyPacket(pkt)
	if out.Action != syslog.ActionReject {
		t.Fatalf("ctrl: want ActionReject, got %v (form=%s)", out.Action, out.Form)
	}
	if out.Form != "ctrl" {
		t.Fatalf("ctrl: want form=ctrl, got %s", out.Form)
	}
}

// TestSyslogDirty_Misaligned feeds a body with no PRI (<NN>) and
// no RFC3164 timestamp. The dirty parser must accept the body
// (ActionWrite) and label the form "misaligned" so the operator can
// grep the audit log.
func TestSyslogDirty_Misaligned(t *testing.T) {
	pkt := []byte("relay-forwarded body without header fields")

	out := syslog.ParseDirtyPacket(pkt)
	if out.Action != syslog.ActionWrite {
		t.Fatalf("misaligned: want ActionWrite, got %v (form=%s)", out.Action, out.Form)
	}
	if out.Form != "misaligned" {
		t.Fatalf("misaligned: want form=misaligned, got %s", out.Form)
	}
	if out.Raw == "" {
		t.Fatalf("misaligned: write path must produce Raw, got empty")
	}
}

// -----------------------------------------------------------------------------
// Webhook fixtures
// -----------------------------------------------------------------------------

// TestWebhookDirty_GBK_Body feeds a Feishu body whose payload bytes
// are GBK-encoded. The dirty parser must persist the raw bytes for
// forensic replay and audit the "gbk" form.
func TestWebhookDirty_GBK_Body(t *testing.T) {
	gbk := []byte{0xD6, 0xF7, 0xCC, 0xE1, 0xC3, 0xFB, ':', ' ', 'o', 'k'}
	out := webhook.ParseFeishuDirty(gbk)
	if out.Action != webhook.ActionWrite {
		t.Fatalf("webhook gbk: want ActionWrite, got %v (form=%s)", out.Action, out.Form)
	}
	if out.Form != "gbk" {
		t.Fatalf("webhook gbk: want form=gbk, got %s", out.Form)
	}
	if len(out.Raw) == 0 {
		t.Fatalf("webhook gbk: must preserve Raw bytes for forensic replay")
	}
}

// TestWebhookDirty_Overlong feeds a Feishu body whose assembled
// raw_text exceeds 2 KiB. The dirty parser must truncate to
// MaxRawTextBytes and tag the form "overlong".
func TestWebhookDirty_Overlong(t *testing.T) {
	padding := bytes.Repeat([]byte("B"), 3*1024)
	body := []byte(`{"title":"long","content":"` + string(padding) + `","timestamp":1735000000}`)
	out := webhook.ParseFeishuDirty(body)
	if out.Action != webhook.ActionTruncate {
		t.Fatalf("webhook overlong: want ActionTruncate, got %v (form=%s)", out.Action, out.Form)
	}
	if out.Form != "overlong" {
		t.Fatalf("webhook overlong: want form=overlong, got %s", out.Form)
	}
	if !strings.Contains(out.Raw, "truncated@2KB") {
		t.Fatalf("webhook overlong: missing truncation marker, tail=%q",
			out.Raw[len(out.Raw)-32:])
	}
}

// TestWebhookDirty_MissingTimestamp feeds a Feishu JSON body with
// no timestamp field. The dirty parser must accept (ActionWrite),
// stamp the timestamp with time.Now(), and audit "missing_time".
func TestWebhookDirty_MissingTimestamp(t *testing.T) {
	before := time.Now().Add(-2 * time.Second)
	body := []byte(`{"title":"ticket","content":"no ts"}`)
	out := webhook.ParseFeishuDirty(body)
	after := time.Now().Add(2 * time.Second)

	if out.Action != webhook.ActionWrite {
		t.Fatalf("webhook missing_time: want ActionWrite, got %v (form=%s)", out.Action, out.Form)
	}
	if out.Form != "missing_time" {
		t.Fatalf("webhook missing_time: want form=missing_time, got %s", out.Form)
	}
	if out.Timestamp.Before(before) || out.Timestamp.After(after) {
		t.Fatalf("webhook missing_time: timestamp %v not within [%v, %v]",
			out.Timestamp, before, after)
	}
}

// TestWebhookDirty_NonJSON feeds a Feishu body that isn't JSON at
// all (an HTML error page fragment). The dirty parser must accept
// the raw bytes and tag the form "non_json".
func TestWebhookDirty_NonJSON(t *testing.T) {
	body := []byte("<html><body>502 Bad Gateway</body></html>")
	out := webhook.ParseFeishuDirty(body)
	if out.Action != webhook.ActionWrite {
		t.Fatalf("webhook non_json: want ActionWrite, got %v (form=%s)", out.Action, out.Form)
	}
	if out.Form != "non_json" {
		t.Fatalf("webhook non_json: want form=non_json, got %s", out.Form)
	}
	if !strings.Contains(out.Raw, "502 Bad Gateway") {
		t.Fatalf("webhook non_json: raw must preserve body, got %q", out.Raw)
	}
}

// -----------------------------------------------------------------------------
// Store-level: sanitizeRaw contract via the public Insert path
// -----------------------------------------------------------------------------

// freshStoreForDirty opens an isolated SQLite store in a temp dir
// so the dirty-form tests start from a clean table. The cleanup
// hook closes the store when the test (or subtest) returns.
//
// This duplicates webhook_signature_test.go's freshStore so the
// real_data_forms_test.go file can be compiled standalone with
// `go test ./tests/real_data_forms_test.go` (per the task proof
// command). The two implementations stay in sync because both
// call store.Open with the same args.
func freshStoreForDirty(t *testing.T) *store.Store {
	t.Helper()
	dir := t.TempDir()
	dbPath := dir + "/hisops.db"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

// TestStoreInsert_TruncatesOverlongRaw feeds a 4 KiB raw_text into
// Store.Insert. The store must truncate to MaxRawTextBytes + marker
// and accept the row (no error).
func TestStoreInsert_TruncatesOverlongRaw(t *testing.T) {
	st := freshStoreForDirty(t)
	ctx := context.Background()

	overlong := strings.Repeat("X", 4*1024)
	ev := store.Event{
		Source: "hissql", BizType: "register", Count: 1,
		DeviceID: "dev1", TsMs: time.Now().UnixMilli(), Seq: 1,
		MachineID: "pod-a", Raw: overlong,
	}
	inserted, err := st.Insert(ctx, ev)
	if err != nil {
		t.Fatalf("store.Insert: want nil err, got %v", err)
	}
	if !inserted {
		t.Fatalf("store.Insert: want inserted=true, got false (dedup?)")
	}

	// Read it back and confirm truncation.
	recent, err := st.Recent(ctx, 1)
	if err != nil {
		t.Fatalf("store.Recent: %v", err)
	}
	if len(recent) != 1 {
		t.Fatalf("store.Recent: want 1 row, got %d", len(recent))
	}
	if !strings.Contains(recent[0].Raw, "truncated@2KB") {
		t.Fatalf("store.Insert: raw must contain marker, tail=%q",
			recent[0].Raw[len(recent[0].Raw)-32:])
	}
	if len(recent[0].Raw) > store.MaxRawTextBytes+len("...[truncated@2KB]") {
		t.Fatalf("store.Insert: raw must be <= 2 KiB+marker, got %d",
			len(recent[0].Raw))
	}
}

// TestStoreInsert_RejectsControlCharRaw feeds a raw_text containing
// a NUL byte. The store must reject (no row written) and surface
// ErrControlCharInRaw.
func TestStoreInsert_RejectsControlCharRaw(t *testing.T) {
	st := freshStoreForDirty(t)
	ctx := context.Background()

	ev := store.Event{
		Source: "hissql", BizType: "register", Count: 1,
		DeviceID: "dev2", TsMs: time.Now().UnixMilli(), Seq: 1,
		MachineID: "pod-a", Raw: "ok\x00not ok",
	}
	inserted, err := st.Insert(ctx, ev)
	if err == nil {
		t.Fatalf("store.Insert: want ErrControlCharInRaw, got nil err")
	}
	if err != store.ErrControlCharInRaw {
		// Be tolerant of wrapped errors but require the sentinel.
		if !strings.Contains(err.Error(), "control character") {
			t.Fatalf("store.Insert: want control-char error, got %v", err)
		}
	}
	if inserted {
		t.Fatalf("store.Insert: control-char reject must not insert, got true")
	}

	// Confirm no row written.
	n, err := st.Count(ctx)
	if err != nil {
		t.Fatalf("store.Count: %v", err)
	}
	if n != 0 {
		t.Fatalf("store.Insert: reject must leave 0 rows, got %d", n)
	}
}
