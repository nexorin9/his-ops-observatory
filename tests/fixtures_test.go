// Package tests — fixtures_test.go: validates the 8 representative
// demo fixtures under tests/fixtures/.
//
// Per task.json T29 ("Demo 替身数据"), every fixture must:
//  1. Load without error.
//  2. Carry the structural fields a corresponding collector would
//     actually consume (Feishu envelope / ImapTicket / SNMP varbinds
//     / hissql row+summary / 7-day event stream / 6-category dirty
//     syslog / Feishu card template).
//  3. Be free of any patient-identifying field name. Forbidden
//     keywords (case-insensitive, in any JSON key, JSON value, or
//     raw line): patient_id, name, id_card, phone, address,
//     inpatient_no.
//
// The test intentionally treats the dirty_syslog_6.txt file as a
// blob of raw bytes (the first line is GBK-encoded, the second has
// a leading BOM, the third is overlong, etc.) — the test only
// checks structural line count and that no PII keyword appears.
package tests

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// piiKeywords is the closed set of forbidden identifiers. Match is
// case-insensitive substring on the lowercased file body. Each
// keyword must NOT appear anywhere in any fixture.
var piiKeywords = []string{
	"patient_id",
	"name",
	"id_card",
	"phone",
	"address",
	"inpatient_no",
}

// piiRegex is a single precompiled regex for fast negative scan.
// We use word boundaries so "named" doesn't trip on "name" — the
// intent is to forbid patient-identifying fields, not English words.
//
// Compiled once at init for the whole suite.
var piiRegex = regexp.MustCompile(`(?i)\b(` + strings.Join(piiKeywords, "|") + `)\b`)

// fixturesDir is the absolute path to the fixtures directory. Tests
// run with the package working dir as cmd's test root, so the
// relative path is stable.
const fixturesDir = "fixtures"

// readFixture loads a fixture file as bytes. Binary files (dirty syslog)
// load as-is; JSON files load as UTF-8.
func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	p := filepath.Join(fixturesDir, name)
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	return b
}

// assertNoPII scans the body for any forbidden PII keyword. Uses a
// precompiled word-boundary regex so substrings inside JSON keys
// (e.g. "hostname") don't false-positive. Failures print the first
// offending match.
func assertNoPII(t *testing.T, name string, body []byte) {
	t.Helper()
	if loc := piiRegex.FindIndex(body); loc != nil {
		t.Errorf("fixture %s contains forbidden PII keyword %q at offset %d",
			name, string(body[loc[0]:loc[1]]), loc[0])
	}
}

// ----------------------------------------------------------------------------
// 1. feishu_event.json — Feishu URL verification + signed event envelope
// ----------------------------------------------------------------------------

func TestFixture_FeishuEvent(t *testing.T) {
	body := readFixture(t, "feishu_event.json")
	assertNoPII(t, "feishu_event.json", body)

	var env struct {
		Challenge string `json:"challenge"`
		Type      string `json:"type"`
		Header    struct {
			EventID    string `json:"event_id"`
			EventType  string `json:"event_type"`
			CreateTime string `json:"create_time"`
			Token      string `json:"token"`
			AppID      string `json:"app_id"`
		} `json:"header"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("feishu_event.json: invalid json: %v", err)
	}
	if env.Challenge == "" {
		t.Error("feishu_event.json: challenge must be non-empty (URL verification contract)")
	}
	if env.Type != "url_verification" {
		t.Errorf("feishu_event.json: type=%q, want url_verification", env.Type)
	}
	if env.Header.EventID == "" {
		t.Error("feishu_event.json: header.event_id must be non-empty")
	}
	if env.Header.CreateTime == "" {
		t.Error("feishu_event.json: header.create_time must be present (epoch seconds)")
	}
	if env.Header.AppID == "" {
		t.Error("feishu_event.json: header.app_id must be present")
	}
}

// ----------------------------------------------------------------------------
// 2. imap_manual.json — manual ticket envelope (POST /webhook/imap)
// ----------------------------------------------------------------------------

func TestFixture_ImapManual(t *testing.T) {
	body := readFixture(t, "imap_manual.json")
	assertNoPII(t, "imap_manual.json", body)

	var tk struct {
		Title    string `json:"title"`
		Severity string `json:"severity"`
		Reporter string `json:"reporter"`
		Body     string `json:"body"`
		RefID    string `json:"ref_id"`
	}
	if err := json.Unmarshal(body, &tk); err != nil {
		t.Fatalf("imap_manual.json: invalid json: %v", err)
	}
	if strings.TrimSpace(tk.Title) == "" {
		t.Error("imap_manual.json: title is required")
	}
	if len(tk.Title) > 200 {
		t.Errorf("imap_manual.json: title too long (%d > 200)", len(tk.Title))
	}
	if tk.Severity != "" {
		switch tk.Severity {
		case "info", "warn", "critical":
		default:
			t.Errorf("imap_manual.json: severity=%q, want info|warn|critical", tk.Severity)
		}
	}
	if len(tk.Body) > 4096 {
		t.Errorf("imap_manual.json: body too long (%d > 4096)", len(tk.Body))
	}
	if tk.Reporter == "" {
		t.Error("imap_manual.json: reporter should be present (operator badge or alias)")
	}
}

// ----------------------------------------------------------------------------
// 3. snmp_printer.json — SNMP v2c GetResponse-shaped payload
// ----------------------------------------------------------------------------

func TestFixture_SNMPPrinter(t *testing.T) {
	body := readFixture(t, "snmp_printer.json")
	assertNoPII(t, "snmp_printer.json", body)

	var pkt struct {
		Version     string `json:"version"`
		Community   string `json:"community"`
		RequestID   int    `json:"request_id"`
		ErrorStatus int    `json:"error_status"`
		Varbinds    []struct {
			OID   string `json:"oid"`
			Type  string `json:"type"`
			Value string `json:"value"`
		} `json:"varbinds"`
	}
	if err := json.Unmarshal(body, &pkt); err != nil {
		t.Fatalf("snmp_printer.json: invalid json: %v", err)
	}
	if pkt.Version == "" {
		t.Error("snmp_printer.json: version required (e.g. v2c)")
	}
	if pkt.Community == "" {
		t.Error("snmp_printer.json: community required")
	}
	if len(pkt.Varbinds) == 0 {
		t.Error("snmp_printer.json: at least one varbind required")
	}
	for i, vb := range pkt.Varbinds {
		if vb.OID == "" {
			t.Errorf("snmp_printer.json: varbinds[%d].oid empty", i)
		}
		if vb.Type == "" {
			t.Errorf("snmp_printer.json: varbinds[%d].type empty", i)
		}
		if vb.Value == "" {
			t.Errorf("snmp_printer.json: varbinds[%d].value empty", i)
		}
	}
}

// ----------------------------------------------------------------------------
// 4. hissql_register.json — mock://register view aggregate
// ----------------------------------------------------------------------------

func TestFixture_HisSQLRegister(t *testing.T) {
	body := readFixture(t, "hissql_register.json")
	assertNoPII(t, "hissql_register.json", body)

	var v struct {
		View     string `json:"view"`
		PolledAt string `json:"polled_at"`
		Rows     []struct {
			RowID       int   `json:"row_id"`
			Count       int64 `json:"count"`
			AmountTotal int64 `json:"amount_total"`
		} `json:"rows"`
		Summary struct {
			RowCount    int   `json:"row_count"`
			CountTotal  int64 `json:"count_total"`
			AmountTotal int64 `json:"amount_total"`
		} `json:"summary"`
	}
	if err := json.Unmarshal(body, &v); err != nil {
		t.Fatalf("hissql_register.json: invalid json: %v", err)
	}
	if v.View != "register" {
		t.Errorf("hissql_register.json: view=%q, want register", v.View)
	}
	if len(v.Rows) != 5 {
		t.Errorf("hissql_register.json: rows=%d, want 5 (representative sample)", len(v.Rows))
	}
	if v.Summary.RowCount != len(v.Rows) {
		t.Errorf("hissql_register.json: summary.row_count=%d != rows=%d",
			v.Summary.RowCount, len(v.Rows))
	}
	// Cross-row consistency: summary.count_total == sum(rows[].count)
	var sumCount int64
	var sumAmt int64
	for _, r := range v.Rows {
		sumCount += r.Count
		sumAmt += r.AmountTotal
	}
	if v.Summary.CountTotal != sumCount {
		t.Errorf("hissql_register.json: summary.count_total=%d != Σrows=%d",
			v.Summary.CountTotal, sumCount)
	}
	if v.Summary.AmountTotal != sumAmt {
		t.Errorf("hissql_register.json: summary.amount_total=%d != Σrows=%d",
			v.Summary.AmountTotal, sumAmt)
	}
}

// ----------------------------------------------------------------------------
// 5. hissql_pay.json — mock://pay view aggregate
// ----------------------------------------------------------------------------

func TestFixture_HisSQLPay(t *testing.T) {
	body := readFixture(t, "hissql_pay.json")
	assertNoPII(t, "hissql_pay.json", body)

	var v struct {
		View string `json:"view"`
		Rows []struct {
			RowID       int   `json:"row_id"`
			Count       int64 `json:"count"`
			AmountTotal int64 `json:"amount_total"`
		} `json:"rows"`
		Summary struct {
			RowCount    int   `json:"row_count"`
			CountTotal  int64 `json:"count_total"`
			AmountTotal int64 `json:"amount_total"`
		} `json:"summary"`
	}
	if err := json.Unmarshal(body, &v); err != nil {
		t.Fatalf("hissql_pay.json: invalid json: %v", err)
	}
	if v.View != "pay" {
		t.Errorf("hissql_pay.json: view=%q, want pay", v.View)
	}
	if len(v.Rows) != 5 {
		t.Errorf("hissql_pay.json: rows=%d, want 5", len(v.Rows))
	}
	if v.Summary.RowCount != len(v.Rows) {
		t.Errorf("hissql_pay.json: summary.row_count=%d != rows=%d",
			v.Summary.RowCount, len(v.Rows))
	}
}

// ----------------------------------------------------------------------------
// 6. weekly_7d.jsonl — 7-day event stream, 5-min cadence, mix of normal/anomalous
// ----------------------------------------------------------------------------

func TestFixture_Weekly7d(t *testing.T) {
	body := readFixture(t, "weekly_7d.jsonl")
	assertNoPII(t, "weekly_7d.jsonl", body)

	sc := bufio.NewScanner(strings.NewReader(string(body)))
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024) // allow up to 1 MiB per line
	daysSeen := map[string]int{}
	normalCount := 0
	anomalyCount := 0
	totalLines := 0
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		totalLines++
		var row struct {
			Ts      string `json:"ts"`
			Source  string `json:"source"`
			BizType string `json:"biz_type"`
			Count   int    `json:"count"`
			Anomaly bool   `json:"anomaly"`
		}
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Errorf("weekly_7d.jsonl: line %d invalid json: %v", totalLines, err)
			continue
		}
		if row.Ts == "" {
			t.Errorf("weekly_7d.jsonl: line %d missing ts", totalLines)
		}
		if row.Source == "" {
			t.Errorf("weekly_7d.jsonl: line %d missing source", totalLines)
		}
		// Day bucket — must span 7 distinct days.
		day := row.Ts[:10]
		daysSeen[day]++
		if row.Anomaly {
			anomalyCount++
		} else {
			normalCount++
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("weekly_7d.jsonl: scan: %v", err)
	}
	if len(daysSeen) != 7 {
		t.Errorf("weekly_7d.jsonl: distinct days=%d, want 7 (got %v)",
			len(daysSeen), daysSeen)
	}
	if normalCount == 0 {
		t.Error("weekly_7d.jsonl: zero normal rows — fixture must include baseline traffic")
	}
	if anomalyCount == 0 {
		t.Error("weekly_7d.jsonl: zero anomaly rows — fixture must include at least one anomaly")
	}
	if totalLines < 28 {
		t.Errorf("weekly_7d.jsonl: totalLines=%d, want ≥28 (5-min cadence over 7 days would be ~2000, but 7-day representative sample ≥ 28)", totalLines)
	}
}

// ----------------------------------------------------------------------------
// 7. dirty_syslog_6.txt — 6 representative dirty syslog inputs
// ----------------------------------------------------------------------------

func TestFixture_DirtySyslog6(t *testing.T) {
	body := readFixture(t, "dirty_syslog_6.txt")
	assertNoPII(t, "dirty_syslog_6.txt", body)

	// Split on \n; the file is a sequence of raw bytes with at least
	// 6 newline-terminated "packets". The empty / whitespace-only
	// packet (line 4) is intentionally a line with only spaces, so
	// we use Split with -1 to keep trailing empty lines.
	lines := strings.Split(string(body), "\n")
	nonEmpty := 0
	for _, ln := range lines {
		if len(ln) > 0 {
			nonEmpty++
		}
	}
	if nonEmpty < 6 {
		t.Errorf("dirty_syslog_6.txt: %d non-empty lines, want ≥6 (one per dirty form)", nonEmpty)
	}

	// Verify each dirty form is represented in the file body.
	// 1. GBK — file must contain non-UTF-8 bytes (the GBK-encoded host token).
	if !hasInvalidUTF8(body) {
		t.Error("dirty_syslog_6.txt: missing GBK-encoded bytes (line 1 should fail utf8.Valid)")
	}
	// 2. BOM — leading BOM (EF BB BF) somewhere in the file.
	if !bytesContains(body, []byte{0xEF, 0xBB, 0xBF}) {
		t.Error("dirty_syslog_6.txt: missing UTF-8 BOM (line 2 should start with EF BB BF)")
	}
	// 3. Overlong — total file size > 4 KiB (line 3 is 4500+ bytes).
	if len(body) < 4096 {
		t.Errorf("dirty_syslog_6.txt: size=%d, want ≥4096 (overlong line should push total past 4 KiB)", len(body))
	}
	// 4. Whitespace-only line present.
	hasWhitespaceLine := false
	for _, ln := range strings.Split(string(body), "\n") {
		if ln != "" && strings.TrimSpace(ln) == "" {
			hasWhitespaceLine = true
			break
		}
	}
	if !hasWhitespaceLine {
		t.Error("dirty_syslog_6.txt: missing whitespace-only line (empty/blank form)")
	}
	// 5. Control character (0x00..0x08) present.
	if !hasControlChar(body) {
		t.Error("dirty_syslog_6.txt: missing C0 control character (0x00-0x08)")
	}
	// 6. Misaligned header — a line with neither <PRI> nor Mmm DD HH:MM:SS prefix.
	if !hasMisalignedLine(lines) {
		t.Error("dirty_syslog_6.txt: missing misaligned-header line (no <PRI>, no TIMESTAMP)")
	}
}

func hasInvalidUTF8(b []byte) bool {
	for i := 0; i < len(b); {
		_, size := decodeOneRune(b[i:])
		if size == 0 {
			return true
		}
		if size == 1 {
			// 0x80..0xFF that is not a valid UTF-8 continuation
			if b[i] >= 0x80 {
				return true
			}
		}
		i += size
	}
	return false
}

// decodeOneRune is a tiny UTF-8 decoder that returns the rune size
// without importing unicode/utf8 (keeps this test self-contained).
func decodeOneRune(b []byte) (rune, int) {
	if len(b) == 0 {
		return 0, 0
	}
	switch {
	case b[0] < 0x80:
		return rune(b[0]), 1
	case b[0] < 0xC2:
		return 0, 1 // invalid leading byte
	case b[0] < 0xE0:
		if len(b) < 2 || b[1]&0xC0 != 0x80 {
			return 0, 1
		}
		return rune(b[0]&0x1F)<<6 | rune(b[1]&0x3F), 2
	case b[0] < 0xF0:
		if len(b) < 3 || b[1]&0xC0 != 0x80 || b[2]&0xC0 != 0x80 {
			return 0, 1
		}
		return rune(b[0]&0x0F)<<12 | rune(b[1]&0x3F)<<6 | rune(b[2]&0x3F), 3
	case b[0] < 0xF5:
		if len(b) < 4 || b[1]&0xC0 != 0x80 || b[2]&0xC0 != 0x80 || b[3]&0xC0 != 0x80 {
			return 0, 1
		}
		return rune(b[0]&0x07)<<18 | rune(b[1]&0x3F)<<12 | rune(b[2]&0x3F)<<6 | rune(b[3]&0x3F), 4
	}
	return 0, 1
}

func hasControlChar(b []byte) bool {
	for _, c := range b {
		if c < 0x09 {
			return true
		}
	}
	return false
}

func bytesContains(haystack, needle []byte) bool {
	if len(needle) == 0 {
		return true
	}
	for i := 0; i+len(needle) <= len(haystack); i++ {
		match := true
		for j := 0; j < len(needle); j++ {
			if haystack[i+j] != needle[j] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

// hasTimePrefix matches "Mmm DD HH:MM:SS" syslog timestamp start.
// Used to detect the "misaligned" form (no <PRI> AND no time).
func hasTimePrefix(line string) bool {
	if len(line) < 15 {
		return false
	}
	months := map[string]bool{
		"Jan": true, "Feb": true, "Mar": true, "Apr": true,
		"May": true, "Jun": true, "Jul": true, "Aug": true,
		"Sep": true, "Oct": true, "Nov": true, "Dec": true,
	}
	return months[line[0:3]] && line[3] == ' '
}

func hasMisalignedLine(lines []string) bool {
	for _, ln := range lines {
		if ln == "" {
			continue
		}
		if !strings.HasPrefix(ln, "<") && !hasTimePrefix(ln) {
			return true
		}
	}
	return false
}

// ----------------------------------------------------------------------------
// 8. feishu_card_template.json — interactive card for webhook delivery
// ----------------------------------------------------------------------------

func TestFixture_FeishuCardTemplate(t *testing.T) {
	body := readFixture(t, "feishu_card_template.json")
	assertNoPII(t, "feishu_card_template.json", body)

	var card struct {
		MsgType string `json:"msg_type"`
		Card    struct {
			Config  map[string]any `json:"config"`
			Header  map[string]any `json:"header"`
			Elements []map[string]any `json:"elements"`
		} `json:"card"`
	}
	if err := json.Unmarshal(body, &card); err != nil {
		t.Fatalf("feishu_card_template.json: invalid json: %v", err)
	}
	if card.MsgType != "interactive" {
		t.Errorf("feishu_card_template.json: msg_type=%q, want interactive", card.MsgType)
	}
	if len(card.Card.Elements) == 0 {
		t.Error("feishu_card_template.json: card.elements must not be empty")
	}
	// At least one element must be a div with a lark_md body (event summary).
	hasSummary := false
	for _, el := range card.Card.Elements {
		if el["tag"] == "div" {
			if t_, ok := el["text"].(map[string]any); ok {
				if t_["tag"] == "lark_md" {
					if content, ok := t_["content"].(string); ok && content != "" {
						hasSummary = true
					}
				}
			}
		}
	}
	if !hasSummary {
		t.Error("feishu_card_template.json: missing div+lark_md summary element")
	}
	// At least one action with a jump URL.
	hasJump := false
	for _, el := range card.Card.Elements {
		if el["tag"] == "action" {
			if acts, ok := el["actions"].([]any); ok {
				for _, a := range acts {
					if am, ok := a.(map[string]any); ok {
						if u, ok := am["url"].(string); ok && strings.HasPrefix(u, "http") {
							hasJump = true
						}
					}
				}
			}
		}
	}
	if !hasJump {
		t.Error("feishu_card_template.json: missing action button with jump URL")
	}
}
