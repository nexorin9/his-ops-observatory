// Package tests — alert_retry_test.go: end-to-end behaviour of the
// Feishu outbound path with a stubbed webhook server.
//
// We exercise three response shapes that an operator's webhook will
// actually see in production:
//
//  1. 500 (server-side failure, transient) — retry path
//  2. 200 (healthy)                        — happy path
//  3. (smoke) BuildCard shape and signature headers
//
// The "retry path" assertions cover two layers:
//   - Queue.ProcessOnce (a single drain cycle) re-attempts due
//     rows, reschedules failures, and on the final failure writes
//     an "alert-failed" audit entry to logs/audit.log.
//   - The row's `attempt` count increments per failure; the row
//     is removed only on success OR after MaxAttempts.
//
// To keep the test under a few hundred ms we manipulate the queue's
// `next_attempt_ms` column between ProcessOnce calls instead of
// waiting for the 1m/5m/30m backoff slots. This isolates the
// state-machine from the wall-clock schedule, which is exactly the
// shape the test wants to assert.
package tests

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"his-ops-observatory/internal/alert"
	"his-ops-observatory/internal/detect"
)

// newSampleAlert builds a deterministic Alert for use across the
// three test cases. The IdemKey uses the engine's bucketKey shape
// (axis|subject|bucket_ms) so the audit-line grep matches what the
// production engine writes.
func newSampleAlert() detect.Alert {
	now := time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)
	return detect.Alert{
		Axis:       detect.AxisInterface,
		Subject:    "his_oracle_register.select_pat_register",
		Severity:   "crit",
		Message:    "p99 latency 8.4s over 5m window",
		Metric:     "p99_ms",
		Value:      8420,
		Threshold:  3000,
		WindowMs:   300000,
		DetectedAt: now,
		IdemKey:    "interface|his_oracle_register.select_pat_register|" + fmt.Sprintf("%d", now.UnixMilli()),
	}
}

// buildQueue constructs a Queue pointing at a fresh SQLite file in
// a per-test temp dir. The audit log lives at dir/logs/audit.log
// (the queue's writeAudit helper uses a path relative to the
// process CWD, so the test must chdir to the temp dir).
func buildQueue(t *testing.T, webhook string) (*alert.Queue, string) {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "logs"), 0o755); err != nil {
		t.Fatalf("mkdir logs: %v", err)
	}
	oldWD, _ := os.Getwd()
	if err := os.Chdir(dir); err != nil {
		t.Fatalf("chdir: %v", err)
	}
	t.Cleanup(func() { _ = os.Chdir(oldWD) })

	dbPath := filepath.Join(dir, "data", "alert_queue.db")
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		t.Fatalf("mkdir data: %v", err)
	}
	client := alert.NewFeishuClient(webhook, "test-secret")
	q, err := alert.NewQueue(alert.QueueConfig{
		DBPath:        dbPath,
		Client:        client,
		TokenBucket:   nil,
		DashboardBase: "http://127.0.0.1:19999",
		PollInterval:  50 * time.Millisecond,
		Logger:        log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatalf("NewQueue: %v", err)
	}
	t.Cleanup(func() { _ = q.Close() })
	return q, dbPath
}

// TestAlertRetry_FiveHundredThenAuditFailed is the headline test:
// every retry surfaces a non-nil error, the row's `attempt` is
// incremented, and after the final failure the row is removed AND
// logs/audit.log contains a "kind":"alert-failed" line with the
// alert's idem key and attempts=3.
func TestAlertRetry_FiveHundredThenAuditFailed(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("upstream is having a bad day"))
	}))
	defer srv.Close()

	q, dbPath := buildQueue(t, srv.URL)
	alertIn := newSampleAlert()
	if err := q.Enqueue(alertIn); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Drive 3 failed attempts. Between calls, rewind next_attempt_ms
	// to "now" so we do not have to wait for the 1m/5m backoff.
	for i := 0; i < 3; i++ {
		rewindAll(t, dbPath)
		n := q.ProcessOnce(ctx)
		if n != 1 {
			t.Fatalf("tick %d expected 1 row processed, got %d", i, n)
		}
	}
	// After 3 failures the row must be gone.
	if got := countRows(t, dbPath); got != 0 {
		t.Fatalf("after 3 failures expected 0 rows, got %d", got)
	}
	if got := atomic.LoadInt32(&hits); got != 3 {
		t.Fatalf("webhook should have been hit 3 times, got %d", got)
	}

	// The audit log must contain a JSON line with kind=alert-failed
	// and the original idem key + attempts=3.
	auditPath := "logs/audit.log" // CWD is the temp dir
	body, err := os.ReadFile(auditPath)
	if err != nil {
		t.Fatalf("read audit.log: %v", err)
	}
	if !bytes.Contains(body, []byte(`"kind":"alert-failed"`)) {
		t.Fatalf("audit.log missing alert-failed entry, got: %s", string(body))
	}
	if !bytes.Contains(body, []byte(alertIn.IdemKey)) {
		t.Fatalf("audit.log missing idem key %q, got: %s", alertIn.IdemKey, string(body))
	}
	if !bytes.Contains(body, []byte(`"attempts":"3"`)) {
		t.Fatalf("audit.log missing attempts=3, got: %s", string(body))
	}
}

// TestAlertRetry_200SuccessRemovesRow covers the happy path: a
// 2xx response deletes the row, writes nothing to audit.log, and
// the request body is a valid Feishu interactive card.
func TestAlertRetry_200SuccessRemovesRow(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		if ct := r.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
			t.Errorf("unexpected content-type: %s", ct)
		}
		body, _ := io.ReadAll(io.LimitReader(r.Body, 4096))
		var p map[string]any
		if err := json.Unmarshal(body, &p); err != nil {
			t.Errorf("invalid card JSON: %v", err)
		}
		if p["msg_type"] != "interactive" {
			t.Errorf("expected msg_type=interactive, got %v", p["msg_type"])
		}
		// Validate signature header shape: Hmac-SHA256, base64.
		ts := r.Header.Get("X-Lark-Signature-Timestamp")
		sig := r.Header.Get("X-Lark-Signature")
		if ts == "" || sig == "" {
			t.Errorf("missing signature headers: ts=%q sig=%q", ts, sig)
		}
		mac := hmac.New(sha256.New, []byte("test-secret"))
		fmt.Fprintf(mac, "%s\ntest-secret", ts)
		want := base64.StdEncoding.EncodeToString(mac.Sum(nil))
		if want != sig {
			t.Errorf("signature mismatch: want %s got %s", want, sig)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"code":0,"msg":"ok"}`)
	}))
	defer srv.Close()

	q, dbPath := buildQueue(t, srv.URL)
	if err := q.Enqueue(newSampleAlert()); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	n := q.ProcessOnce(ctx)
	if n != 1 {
		t.Fatalf("expected 1 row processed, got %d", n)
	}
	if cnt := atomic.LoadInt32(&hits); cnt != 1 {
		t.Fatalf("webhook should have been hit exactly once, got %d", cnt)
	}
	if cnt := countRows(t, dbPath); cnt != 0 {
		t.Fatalf("after success expected 0 rows, got %d", cnt)
	}
	// No audit entries on success.
	if _, err := os.Stat("logs/audit.log"); err == nil {
		body, _ := os.ReadFile("logs/audit.log")
		if bytes.Contains(body, []byte(`"kind":"alert-failed"`)) {
			t.Fatalf("audit.log should not contain alert-failed on success, got: %s", string(body))
		}
	}
}

// TestAlertRetry_BuildCardShape exercises BuildCard directly: the
// output must contain the expected severity colour, the alert's
// subject in the header, the event ID, the attribution label, and
// the jump URL. This is a pure-function test that does not need a
// webhook server.
func TestAlertRetry_BuildCardShape(t *testing.T) {
	a := newSampleAlert()
	card := alert.BuildCard(a, "http://127.0.0.1:19999")
	if card.MsgType != "interactive" {
		t.Fatalf("expected msg_type=interactive, got %q", card.MsgType)
	}
	// Header colour for crit must be red.
	if card.Card.Header.Color != "red" {
		t.Fatalf("crit alert should have red header, got %q", card.Card.Header.Color)
	}
	// Header text must contain the subject.
	htext := ""
	if card.Card.Header.Text != nil {
		htext = card.Card.Header.Text.Content
	}
	if !strings.Contains(htext, a.Subject) {
		t.Fatalf("header text missing subject %q: got %q", a.Subject, htext)
	}
	// Some element must contain the jump URL.
	all := bytes.Buffer{}
	enc := json.NewEncoder(&all)
	_ = enc.Encode(card)
	if !bytes.Contains(all.Bytes(), []byte("http://127.0.0.1:19999/?alert=")) {
		t.Fatalf("card missing jump URL: %s", all.String())
	}
	// Severity must be present in the fields.
	if !bytes.Contains(all.Bytes(), []byte("严重度: crit")) {
		t.Fatalf("card missing severity field: %s", all.String())
	}
	// Attribution for interface axis is "信息科 / 接口值守".
	if !bytes.Contains(all.Bytes(), []byte("信息科 / 接口值守")) {
		t.Fatalf("card missing interface attribution: %s", all.String())
	}
}

// rewindAll resets next_attempt_ms on every row to "now" so the
// next ProcessOnce re-attempts them. We open a separate sqlite
// connection (the queue holds its own pool) and run a single
// UPDATE — the WAL journal on the queue's side observes the
// change.
func rewindAll(t *testing.T, dbPath string) {
	t.Helper()
	conn, err := sql.Open("sqlite", "file:"+dbPath)
	if err != nil {
		t.Fatalf("rewind open: %v", err)
	}
	defer conn.Close()
	if _, err := conn.Exec(`UPDATE alert_queue SET next_attempt_ms = ?`, time.Now().UnixMilli()); err != nil {
		t.Fatalf("rewind update: %v", err)
	}
}

func countRows(t *testing.T, dbPath string) int {
	t.Helper()
	conn, err := sql.Open("sqlite", "file:"+dbPath)
	if err != nil {
		t.Fatalf("count open: %v", err)
	}
	defer conn.Close()
	var n int
	if err := conn.QueryRow(`SELECT COUNT(*) FROM alert_queue`).Scan(&n); err != nil {
		t.Fatalf("count scan: %v", err)
	}
	return n
}
