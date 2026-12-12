// Package tests — webhook_signature_test.go: T6 acceptance.
//
// Covers the four Feishu webhook signature paths required by the task:
//   1. correct signature  → 200, body persisted to the store
//   2. wrong signature     → 401, NO row written
//   3. missing timestamp   → 401, NO row written
//   4. replay (too old)    → 401, NO row written
//
// Plus three guard tests for the IMAP manual intake:
//   5. valid ticket       → 200, row persisted
//   6. missing title      → 400, no row
//   7. unknown method     → 405
//
// Run with:
//   cd his-ops-observatory
//   go test ./tests/... -run TestWebhookSignature -v
//   go test ./tests/... -run TestImapManualIntake -v
package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"his-ops-observatory/internal/collect/webhook"
	"his-ops-observatory/internal/store"
)

const (
	testFeishuSecret = "test-feishu-secret-do-not-use-in-prod"
	testMachineID    = "test-machine"
)

// freshStore opens an isolated SQLite store in a temp dir so each
// subtest starts from a clean table. The cleanup hook closes the
// store when the test (or subtest) returns.
func freshStore(t *testing.T) *store.Store {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "hisops.db")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

// quietLogger returns a slog logger that only emits WARN or higher so
// the test output stays readable. The production logger is the same
// shape but at INFO.
func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelWarn,
	}))
}

// signFeishu produces the headers Feishu would send for a given body.
// Returns the header map ready to attach to an http.Request.
func signFeishu(secret, ts string, body []byte) (string, string) {
	sig := webhook.FormatSignature(secret, ts, body)
	return ts, sig
}

// buildFeishuEvent produces a real (signed) event envelope for the
// happy path. Used by category 1 and category 4.
func buildFeishuEvent() []byte {
	env := map[string]any{
		"schema": "2.0",
		"header": map[string]any{
			"event_id":    "ev_test_001",
			"event_type":  "im.message.receive_v1",
			"create_time": "1735000000",
			"token":       "demo_token",
			"app_id":      "cli_test",
		},
		"event": map[string]any{
			"sender": map[string]any{
				"sender_id": map[string]any{"open_id": "ou_test_sender"},
			},
			"message": map[string]any{
				"message_id": "om_test_msg",
				"chat_id":    "oc_test_chat",
				"chat_type":  "group",
				"message_type": "text",
			},
		},
	}
	b, _ := json.Marshal(env)
	return b
}

// TestWebhookSignature_CorrectSignature verifies that a properly
// signed event reaches the store.
func TestWebhookSignature_CorrectSignature(t *testing.T) {
	st := freshStore(t)
	handler := webhook.FeishuHandler(webhook.FeishuConfig{
		Secret:    testFeishuSecret,
		MachineID: testMachineID,
	}, st, quietLogger())

	body := buildFeishuEvent()
	ts, sig := signFeishu(testFeishuSecret, strconv.FormatInt(time.Now().Unix(), 10), body)

	req := httptest.NewRequest(http.MethodPost, "/webhook/feishu", bytes.NewReader(body))
	req.Header.Set(webhook.HeaderFeishuTimestamp, ts)
	req.Header.Set(webhook.HeaderFeishuSignature, sig)

	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%q", rr.Code, rr.Body.String())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	n, err := st.Count(ctx)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected 1 row in store, got %d", n)
	}
	evs, err := st.Recent(ctx, 1)
	if err != nil {
		t.Fatalf("recent: %v", err)
	}
	if evs[0].Source != "feishu" {
		t.Fatalf("expected source=feishu, got %q", evs[0].Source)
	}
	if evs[0].MachineID != testMachineID {
		t.Fatalf("expected machine_id=%q, got %q", testMachineID, evs[0].MachineID)
	}
}

// TestWebhookSignature_WrongSignature verifies that a tampered body
// is rejected with 401 and the store stays empty.
func TestWebhookSignature_WrongSignature(t *testing.T) {
	st := freshStore(t)
	handler := webhook.FeishuHandler(webhook.FeishuConfig{
		Secret:    testFeishuSecret,
		MachineID: testMachineID,
	}, st, quietLogger())

	body := buildFeishuEvent()
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	// Sign with a different secret.
	_, sig := signFeishu("WRONG-SECRET", ts, body)

	req := httptest.NewRequest(http.MethodPost, "/webhook/feishu", bytes.NewReader(body))
	req.Header.Set(webhook.HeaderFeishuTimestamp, ts)
	req.Header.Set(webhook.HeaderFeishuSignature, sig)

	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d body=%q", rr.Code, rr.Body.String())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	n, err := st.Count(ctx)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 0 {
		t.Fatalf("wrong-sig must not write; got %d rows", n)
	}
}

// TestWebhookSignature_MissingTimestamp covers the case where the
// caller forgets to send X-Feishu-Signature-Timestamp.
func TestWebhookSignature_MissingTimestamp(t *testing.T) {
	st := freshStore(t)
	handler := webhook.FeishuHandler(webhook.FeishuConfig{
		Secret:    testFeishuSecret,
		MachineID: testMachineID,
	}, st, quietLogger())

	body := buildFeishuEvent()
	// Only the signature header; no timestamp.
	_, sig := signFeishu(testFeishuSecret, "1735000000", body)
	req := httptest.NewRequest(http.MethodPost, "/webhook/feishu", bytes.NewReader(body))
	req.Header.Set(webhook.HeaderFeishuSignature, sig)
	// Intentionally do NOT set HeaderFeishuTimestamp.

	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d body=%q", rr.Code, rr.Body.String())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	n, err := st.Count(ctx)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 0 {
		t.Fatalf("missing-ts must not write; got %d rows", n)
	}
}

// TestWebhookSignature_Replay verifies that a request with a too-old
// timestamp is rejected even when the signature is correct.
func TestWebhookSignature_Replay(t *testing.T) {
	st := freshStore(t)
	handler := webhook.FeishuHandler(webhook.FeishuConfig{
		Secret:    testFeishuSecret,
		MachineID: testMachineID,
	}, st, quietLogger())

	body := buildFeishuEvent()
	// Timestamp from 1 hour ago. The handler's MaxSignatureAge is 5m.
	oldTs := strconv.FormatInt(time.Now().Add(-1*time.Hour).Unix(), 10)
	ts, sig := signFeishu(testFeishuSecret, oldTs, body)

	req := httptest.NewRequest(http.MethodPost, "/webhook/feishu", bytes.NewReader(body))
	req.Header.Set(webhook.HeaderFeishuTimestamp, ts)
	req.Header.Set(webhook.HeaderFeishuSignature, sig)

	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d body=%q", rr.Code, rr.Body.String())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	n, err := st.Count(ctx)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 0 {
		t.Fatalf("replay must not write; got %d rows", n)
	}
}

// TestWebhookSignature_UrlVerification covers the handshake path that
// the Feishu console performs when first configuring the endpoint.
// The response body must be the literal challenge string.
func TestWebhookSignature_UrlVerification(t *testing.T) {
	st := freshStore(t)
	handler := webhook.FeishuHandler(webhook.FeishuConfig{
		Secret:    testFeishuSecret,
		MachineID: testMachineID,
	}, st, quietLogger())

	body := []byte(`{"challenge":"feishu-challenge-7f3a4e8b2c1d","type":"url_verification"}`)
	ts, sig := signFeishu(testFeishuSecret, strconv.FormatInt(time.Now().Unix(), 10), body)
	req := httptest.NewRequest(http.MethodPost, "/webhook/feishu", bytes.NewReader(body))
	req.Header.Set(webhook.HeaderFeishuTimestamp, ts)
	req.Header.Set(webhook.HeaderFeishuSignature, sig)

	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%q", rr.Code, rr.Body.String())
	}
	got, _ := io.ReadAll(rr.Body)
	if string(got) != "feishu-challenge-7f3a4e8b2c1d" {
		t.Fatalf("expected challenge echo, got %q", string(got))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	n, err := st.Count(ctx)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 0 {
		t.Fatalf("url_verification must not write events; got %d rows", n)
	}
}

// ----------------------------------------------------------------------------
// IMAP manual intake tests (T6 secondary deliverable).
// ----------------------------------------------------------------------------

// TestImapManualIntake_Valid verifies that a well-formed ticket lands
// in the store with source="imap".
func TestImapManualIntake_Valid(t *testing.T) {
	st := freshStore(t)
	handler := webhook.ImapHandler(webhook.ImapConfig{
		MachineID: testMachineID,
	}, st, quietLogger())

	body := []byte(`{"title":"收费窗口工控机卡死","severity":"warn","reporter":"badge-217","ref_id":"M-2025-1042"}`)
	req := httptest.NewRequest(http.MethodPost, "/webhook/imap", bytes.NewReader(body))
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%q", rr.Code, rr.Body.String())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	evs, err := st.Recent(ctx, 1)
	if err != nil {
		t.Fatalf("recent: %v", err)
	}
	if len(evs) != 1 {
		t.Fatalf("expected 1 row, got %d", len(evs))
	}
	if evs[0].Source != "imap" {
		t.Fatalf("expected source=imap, got %q", evs[0].Source)
	}
	if evs[0].BizType != "manual_ticket" {
		t.Fatalf("expected biz_type=manual_ticket, got %q", evs[0].BizType)
	}
	if evs[0].DeviceID != "badge-217" {
		t.Fatalf("expected device_id=badge-217, got %q", evs[0].DeviceID)
	}
}

// TestImapManualIntake_MissingTitle rejects a ticket with no title.
func TestImapManualIntake_MissingTitle(t *testing.T) {
	st := freshStore(t)
	handler := webhook.ImapHandler(webhook.ImapConfig{
		MachineID: testMachineID,
	}, st, quietLogger())

	body := []byte(`{"severity":"info","reporter":"badge-217"}`)
	req := httptest.NewRequest(http.MethodPost, "/webhook/imap", bytes.NewReader(body))
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d body=%q", rr.Code, rr.Body.String())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	n, _ := st.Count(ctx)
	if n != 0 {
		t.Fatalf("missing-title must not write; got %d rows", n)
	}
}

// TestImapManualIntake_BadMethod rejects non-POST traffic on /webhook/imap.
func TestImapManualIntake_BadMethod(t *testing.T) {
	st := freshStore(t)
	handler := webhook.ImapHandler(webhook.ImapConfig{
		MachineID: testMachineID,
	}, st, quietLogger())

	req := httptest.NewRequest(http.MethodGet, "/webhook/imap", nil)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rr.Code)
	}
}

// TestFormatSignature_Stable ensures the helper output is deterministic
// for fixed inputs (so the curl recipe in the README works on a real
// console).
func TestFormatSignature_Stable(t *testing.T) {
	body := []byte(`{"hello":"world"}`)
	got := webhook.FormatSignature("secret-A", "1735000000", body)
	want := webhook.FormatSignature("secret-A", "1735000000", body)
	if got != want {
		t.Fatalf("non-deterministic: %q vs %q", got, want)
	}
	if got == "" {
		t.Fatal("expected non-empty signature")
	}
	// Tamper test: changing the body must change the signature.
	other := webhook.FormatSignature("secret-A", "1735000000", []byte(`{"hello":"world!"}`))
	if got == other {
		t.Fatal("signature should differ when body differs")
	}
	// Tamper test: changing the secret must change the signature.
	other2 := webhook.FormatSignature("secret-B", "1735000000", body)
	if got == other2 {
		t.Fatal("signature should differ when secret differs")
	}
}

// TestImapTicketValidation exercises the schema validator on edge
// cases the manual-intake handler relies on.
func TestImapTicketValidation(t *testing.T) {
	cases := []struct {
		name string
		tk   webhook.ImapTicket
		ok   bool
	}{
		{"valid minimal", webhook.ImapTicket{Title: "x"}, true},
		{"valid full", webhook.ImapTicket{Title: "x", Severity: "critical", Reporter: "r", Body: "b", RefID: "M-1"}, true},
		{"missing title", webhook.ImapTicket{}, false},
		{"whitespace title", webhook.ImapTicket{Title: "   "}, false},
		{"title too long", webhook.ImapTicket{Title: string(bytes.Repeat([]byte("a"), 201))}, false},
		{"bad severity", webhook.ImapTicket{Title: "x", Severity: "fatal"}, false},
		{"body too long", webhook.ImapTicket{Title: "x", Body: string(bytes.Repeat([]byte("a"), 4097))}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.tk.Validate()
			if tc.ok && err != nil {
				t.Fatalf("expected ok, got %v", err)
			}
			if !tc.ok && err == nil {
				t.Fatalf("expected error, got nil")
			}
		})
	}
}
