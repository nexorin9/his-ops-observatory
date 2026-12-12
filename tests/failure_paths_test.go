// failure_paths_test.go: T20 — verify the four-stream failure
// recovery matrix in one consolidated test file. Each sub-test
// corresponds to one of the four failure modes called out in the
// T20 spec:
//
//	(a) HIS SQL 视图失败 → status='degraded' + audit 'hissql-degraded'
//	                     + 下次 tick 自动重试（不立即退出）
//	(b) syslog UDP 端口被占 → status='degraded' + audit
//	                       'syslog-port-conflict' + 业务改走 webhook
//	(c) SNMP 凭据失效 → 降级 syslog-only + audit 'snmp-degraded'
//	                   reason=consecutive_errors=N
//	(d) webhook 签名失败 → 返回 401 不写 Store + audit
//	                    'webhook-auth-fail' + 同 IP 5/min 静默限速
//
// Hermetic strategy: every sub-test uses t.TempDir() for both the
// SQLite store and the audit log dir, so a parallel `go test ./tests`
// run does not produce cross-test pollution. The hissql / syslog /
// webhook packages use the global audit shortcut (audit.Audit →
// default Auditor); the sub-tests that touch those call audit.Init
// to redirect the default to a temp dir and read back the
// audit-YYYY-MM-DD.log file. The SNMP package uses its own injected
// AuditWriter (memAudit) — reused from snmp_fallback_test.go so
// the assertion shape stays identical to the existing T5 test.
//
// Run with:
//
//	cd his-ops-observatory
//	go test ./tests/... -run TestFailurePaths -v
package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"his-ops-observatory/internal/audit"
	"his-ops-observatory/internal/collect/hissql"
	"his-ops-observatory/internal/collect/snmp"
	"his-ops-observatory/internal/collect/syslog"
	"his-ops-observatory/internal/collect/webhook"
)

// initAuditTemp wires the package-level audit shortcut to a temp
// dir for the duration of the test. Returns the temp dir so the
// caller can read back the audit-YYYY-MM-DD.log file. Safe to call
// from sub-tests because the default is process-global and the
// tests in this file are designed to run sequentially (no t.Parallel).
func initAuditTemp(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	a, err := audit.Init(dir)
	if err != nil {
		t.Fatalf("audit.Init: %v", err)
	}
	t.Cleanup(func() { _ = a.Close() })
	return dir
}

// readAuditFile slurps today's audit-YYYY-MM-DD.log file in dir
// and returns the contents as a single string. Returns an empty
// string when the file does not exist yet (sub-test did not trigger
// any audit row). The audit shortcut writes to a daily-rotated
// file, so we always read today's path.
func readAuditFile(t *testing.T, dir string) string {
	t.Helper()
	day := time.Now().UTC().Format("2006-01-02")
	path := filepath.Join(dir, "audit-"+day+".log")
	body, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return ""
		}
		t.Fatalf("read audit %s: %v", path, err)
	}
	return string(body)
}

// countAuditAction returns the number of audit lines whose JSON
// object contains action="<want>". Lines are JSON-per-line with
// sorted keys, so a substring match on `"action":"<want>"` is
// safe and side-steps the need to unmarshal every line.
func countAuditAction(body, want string) int {
	needle := `"action":"` + want + `"`
	return strings.Count(body, needle)
}

// (no helpers needed — the (b) sub-test uses an inline canary
// bind; see TestFailurePaths_Syslog_PortConflict.)

// -----------------------------------------------------------------------------
// (a) HIS SQL degraded → recovered
// -----------------------------------------------------------------------------

// TestFailurePaths_HisSQL_DegradedThenRecovery is the T20(a) guard:
// a hissql.Collector with a QueryFn that returns an error on the
// first tick must flip Degraded() to true and emit a single
// `hissql-degraded` audit row. After QueryFn is flipped to success,
// the next tick must clear Degraded() and emit a single
// `hissql-recovered` row. The 5s default tick is too long for a unit
// test, so the interval is shortened to 50ms.
func TestFailurePaths_HisSQL_DegradedThenRecovery(t *testing.T) {
	auditDir := initAuditTemp(t)

	st, cleanup := openTempStore(t)
	defer cleanup()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	var mode atomic.Int32 // 0 = error, 1 = ok
	mode.Store(0)
	qfn := func(ctx context.Context, view string) (int64, int64, error) {
		if mode.Load() == 0 {
			return 0, 0, errors.New("hissql: SELECT: connection refused (simulated)")
		}
		return 7, 420, nil
	}

	c := hissql.New(hissql.Config{
		DSN:       "mock://register",
		View:      "register",
		Interval:  50 * time.Millisecond,
		MachineID: "m-test-failpath",
		QueryFn:   qfn,
	}, st, log)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { _ = c.Run(ctx); close(done) }()

	// First tick fires inside Run() so we only need a short
	// window for the error path to be visible. Mode 0 →
	// tick errors → MarkDegraded → audit row + Degraded()=true.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if c.Degraded() {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !c.Degraded() {
		t.Fatal("expected hissql.Degraded()=true after QueryFn error")
	}
	if got, want := c.LastError(), "hissql: SELECT: connection refused (simulated)"; !strings.Contains(got, want) {
		t.Errorf("LastError()=%q, want contains %q", got, want)
	}

	// Flip the seam to success and wait for the next tick to clear
	// the degraded flag.
	mode.Store(1)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if !c.Degraded() {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if c.Degraded() {
		t.Fatal("expected hissql.Degraded()=false after QueryFn recovered")
	}

	cancel()
	<-done

	// Audit log assertions: exactly one rising-edge + one falling-edge
	// row, both with the correct view target.
	body := readAuditFile(t, auditDir)
	if got := countAuditAction(body, "hissql-degraded"); got != 1 {
		t.Errorf("expected 1 hissql-degraded audit row, got %d (body=%s)", got, body)
	}
	if got := countAuditAction(body, "hissql-recovered"); got != 1 {
		t.Errorf("expected 1 hissql-recovered audit row, got %d (body=%s)", got, body)
	}
	// Both rows should target the view name (NOT the DSN value or SQL).
	if !strings.Contains(body, `"target":"register"`) {
		t.Errorf("expected audit target=register, body=%s", body)
	}
	// Reason must be present in the degraded row (truncated form).
	if !strings.Contains(body, `"err":"hissql: SELECT: connection refused (simulated)"`) {
		t.Errorf("expected degraded row to carry err field, body=%s", body)
	}
	// DSN must NEVER appear in the audit log (only the kind).
	if strings.Contains(body, "mock://register") || strings.Contains(body, `"dsn":"mock://`) {
		t.Errorf("audit row leaked DSN value: %s", body)
	}
}

// -----------------------------------------------------------------------------
// (b) syslog UDP port-conflict
// -----------------------------------------------------------------------------

// TestFailurePaths_Syslog_PortConflict is the T20(b) guard: when
// the configured UDP address is already bound, syslog.Server.Run
// must NOT exit; it must mark itself Degraded and emit a
// `syslog-port-conflict` audit row. We bind a sacrificial socket
// on port 0 (kernel-assigned), then point syslog.Server at the
// resolved address. Recovery is intentionally NOT exercised — the
// 30s backoff would make the test flaky; the recovery path is
// covered by the unit-level helper tests in port_conflict_test.go
// (if added) and by the bindWithRetry smoke path in the
// integration test for the daemon.
//
// Platform note: on Windows, two UDP sockets can share the same
// port by default (UDP "port sharing"). The canary check below
// detects this — when the canary bind also succeeds, the kernel
// cannot reproduce a port conflict and the test is skipped. The
// other three sub-tests still cover the failure-recovery matrix.
func TestFailurePaths_Syslog_PortConflict(t *testing.T) {
	auditDir := initAuditTemp(t)

	// 1. Reserve a UDP port via an OS-allocated ephemeral socket.
	probe, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("probe bind: %v", err)
	}
	occupied := probe.LocalAddr().String()

	// 2. Canary: try to bind a second UDP socket to the same
	//    address. If it succeeds, the kernel allows port sharing
	//    and we cannot reproduce a port conflict for this test —
	//    release the probe and skip.
	canary, err := net.ListenPacket("udp", occupied)
	if err == nil {
		canary.Close()
		probe.Close()
		t.Skipf("platform allows two UDP sockets on the same port (%s); the syslog port-conflict path cannot be reproduced here. The other 3 sub-tests still cover the failure-recovery matrix.", occupied)
	}
	// canary failed → port conflict is reproducible; keep the
	// probe bound so syslog's bind attempts keep failing.
	defer probe.Close()

	// 2. Build a syslog.Server pointing at the occupied address.
	st, cleanup := openTempStore(t)
	defer cleanup()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := syslog.New(syslog.Config{
		Addr:      occupied,
		MachineID: "m-test-failpath",
		Workers:   1,
		QueueSize: 8,
		RatePerS:  10,
		Burst:     10,
		Logger:    log,
	}, st, log)

	// 3. Run in a goroutine; ctx cancel stops it after the assertion.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { _ = srv.Run(ctx); close(done) }()

	// 4. The bind fails on the first attempt inside Run →
	// markDegraded → audit row. Poll until the flag is set or the
	// test times out.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srv.Degraded() {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !srv.Degraded() {
		t.Fatal("expected syslog.Degraded()=true after port conflict")
	}
	if got := srv.LastError(); got == "" {
		t.Error("expected non-empty LastError() on degraded path")
	}

	cancel()
	<-done

	// 5. Audit row check: one syslog-port-conflict row targeting
	// the occupied address.
	body := readAuditFile(t, auditDir)
	if got := countAuditAction(body, "syslog-port-conflict"); got < 1 {
		t.Errorf("expected ≥1 syslog-port-conflict audit row, got %d (body=%s)", got, body)
	}
	if !strings.Contains(body, `"target":"`+occupied+`"`) {
		t.Errorf("expected audit target=%s, body=%s", occupied, body)
	}
	if !strings.Contains(body, `"actor":"syslog"`) {
		t.Errorf("expected audit actor=syslog, body=%s", body)
	}
}

// -----------------------------------------------------------------------------
// (c) SNMP bad community → syslog-only fallback
// -----------------------------------------------------------------------------

// TestFailurePaths_SNMP_BadCommunityThenRecovery is the T20(c)
// guard: a snmp.Collector whose SendFn returns errors for the
// configured threshold (3) must flip Degraded to true, write
// audit 'snmp-degraded' with mode='syslog-only' and reason
// 'consecutive_errors=N', and after SendFn is flipped to success
// must clear Degraded and write 'snmp-recovered'. Reuses the
// memAudit pattern (same package) so the assertion shape is
// identical to the existing T5 snmp_fallback_test.go.
func TestFailurePaths_SNMP_BadCommunityThenRecovery(t *testing.T) {
	st, cleanup := openTempStore(t)
	defer cleanup()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ma := &memAudit{}

	var mode atomic.Int32 // 0 = error, 1 = ok
	mode.Store(0)
	sendFn := func(ctx context.Context, target, community, oid string) (string, error) {
		if mode.Load() == 0 {
			return "", errors.New("snmp: read: timeout (simulated)")
		}
		return "ok", nil
	}

	c := snmp.New(snmp.Config{
		Community: "bad-community",
		Targets:   []string{"192.0.2.20:161"},
		Interval:  50 * time.Millisecond,
		MachineID: "m-test-failpath",
		SendFn:    sendFn,
	}, st, log, ma)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { _ = c.Run(ctx); close(done) }()

	// Drive ≥3 error polls.
	time.Sleep(300 * time.Millisecond)
	if !c.Degraded.Load() {
		t.Fatalf("expected snmp Degraded after error threshold, got false (audit=%d)", ma.count())
	}
	if !ma.hasKind("snmp-degraded") {
		t.Fatalf("expected snmp-degraded audit row, got kinds=%v", ma.kind)
	}

	// Validate the audit JSON line shape.
	found := false
	ma.mu.Lock()
	for _, ln := range ma.line {
		var parsed map[string]any
		if err := json.Unmarshal(ln, &parsed); err == nil {
			if parsed["kind"] == "snmp-degraded" &&
				parsed["mode"] == "syslog-only" {
				if reason, ok := parsed["reason"].(string); ok &&
					strings.HasPrefix(reason, "consecutive_errors=") {
					found = true
				}
			}
		}
	}
	ma.mu.Unlock()
	if !found {
		t.Fatalf("expected snmp-degraded line with reason=consecutive_errors=N + mode=syslog-only, lines=%v", ma.line)
	}

	// Flip SendFn to success and wait for recovery.
	mode.Store(1)
	time.Sleep(400 * time.Millisecond)
	if c.Degraded.Load() {
		t.Fatal("expected snmp Degraded to clear after recovery")
	}
	if !ma.hasKind("snmp-recovered") {
		t.Fatalf("expected snmp-recovered audit row, got kinds=%v", ma.kind)
	}
	cancel()
	<-done
}

// -----------------------------------------------------------------------------
// (d) Webhook signature fail → 401, audit + per-IP rate limit
// -----------------------------------------------------------------------------

// TestFailurePaths_Webhook_SignatureFailsThenRateLimited is the
// T20(d) guard: a request to the Feishu handler with a wrong
// signature must return 401, emit a `webhook-auth-fail` audit row,
// and increment the per-IP failure counter. After 5 such failures
// from the same IP (AuthFailMaxPerWindow), the 6th must return 401
// silently — no new audit row. We use AuthFailMiddleware (not the
// AuthFailLimiter test seam) because the limiter's size() method is
// unexported and the audit log assertion alone is sufficient
// evidence that the rate limit engaged.
func TestFailurePaths_Webhook_SignatureFailsThenRateLimited(t *testing.T) {
	auditDir := initAuditTemp(t)

	st := freshStore(t)
	inner := webhook.FeishuHandler(webhook.FeishuConfig{
		Secret:    testFeishuSecret,
		MachineID: testMachineID,
	}, st, quietLogger())

	// Wrap with the AuthFailMiddleware (production path).
	wrapped := webhook.AuthFailMiddleware(inner, quietLogger())
	srv := httptest.NewServer(wrapped)
	defer srv.Close()

	// Build a Feishu-shaped event body and intentionally sign it
	// with a WRONG secret. The handler must return 401.
	body := buildFeishuEvent()
	wrongSecret := "this-secret-is-wrong"
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	_, badSig := signFeishu(wrongSecret, ts, body)

	send := func() int {
		req, err := http.NewRequest("POST", srv.URL+"/webhook/feishu", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("build req: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Lark-Request-Timestamp", ts)
		req.Header.Set("X-Lark-Signature", badSig)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("do: %v", err)
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode
	}

	// First 5 bad requests → 401 + audit row.
	for i := 0; i < webhook.AuthFailMaxPerWindow; i++ {
		if got := send(); got != http.StatusUnauthorized {
			t.Fatalf("attempt %d: status=%d, want 401", i+1, got)
		}
	}

	// Brief wait so the audit shortcut's file writer flushes the
	// 5 rows to disk before we read them back.
	time.Sleep(50 * time.Millisecond)
	body1 := readAuditFile(t, auditDir)
	beforeSilent := countAuditAction(body1, "webhook-auth-fail")
	if beforeSilent != webhook.AuthFailMaxPerWindow {
		t.Fatalf("expected %d webhook-auth-fail rows before silent 401, got %d (body=%s)",
			webhook.AuthFailMaxPerWindow, beforeSilent, body1)
	}
	if got := send(); got != http.StatusUnauthorized {
		t.Fatalf("attempt 6 (silent): status=%d, want 401", got)
	}
	time.Sleep(50 * time.Millisecond)
	body2 := readAuditFile(t, auditDir)
	afterSilent := countAuditAction(body2, "webhook-auth-fail")
	if afterSilent != beforeSilent {
		t.Errorf("expected audit row count to stay at %d after silent 401, got %d (body=%s)",
			beforeSilent, afterSilent, body2)
	}

	// Audit row shape: action=webhook-auth-fail, result=unauthorized,
	// ip redacted to /24 (127.0.0.0/24 here).
	if !strings.Contains(body2, `"action":"webhook-auth-fail"`) {
		t.Errorf("missing action=webhook-auth-fail in body=%s", body2)
	}
	if !strings.Contains(body2, `"result":"unauthorized"`) {
		t.Errorf("missing result=unauthorized in body=%s", body2)
	}
	if !strings.Contains(body2, `"ip":"127.0.0.0/24"`) {
		t.Errorf("expected ip redacted to 127.0.0.0/24, body=%s", body2)
	}
	// Raw sender IP (with port) must NEVER appear in the audit log.
	if strings.Contains(body2, "127.0.0.1:") {
		t.Errorf("audit row leaked full IP:port: %s", body2)
	}
}
