// tests/llm_gateway_test.go — covers internal/llm.Classify against
// httptest.Server mocks for 200 / timeout / parse-fail / 4xx cases
// and asserts the audit sink receives a row on EVERY call (no silent
// drops). Lives under /tests/ per the project convention (round_017
// task 13).
//
// The unreachable test uses a base URL pointing at 127.0.0.1:1 (the
// canonical "always refused" port) and asserts the gateway returns
// a *TransportError with Kind=unreachable, NOT a hang. Combined with
// the env-var override (HISOPS_LLM_BASE_URL) the same scenario is
// the demo.sh fallback path.
package tests

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"his-ops-observatory/internal/llm"
)

// auditCapture is an in-memory AuditSink used to assert that the
// gateway writes one row per Classify call. The real *audit.Writer
// is not used here because the gateway contract is small enough that
// a fake is clearer and keeps the test pure.
type auditCapture struct {
	mu    sync.Mutex
	rows  []llm.CallMeta
	clock func() time.Time
}

func (a *auditCapture) WriteLLMCall(meta llm.CallMeta) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.rows = append(a.rows, meta)
	return nil
}

func (a *auditCapture) all() []llm.CallMeta {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]llm.CallMeta, len(a.rows))
	copy(out, a.rows)
	return out
}

func newTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

// TestClassifyOK exercises the happy path: a provider that returns a
// well-formed ChatResponse with Usage populated. The test asserts
// the gateway decodes the model reply into a typed Classification,
// records an Outcome=ok audit row, and the prompt/completion token
// counts reach the sink.
func TestClassifyOK(t *testing.T) {
	var sawAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat/completions" {
			t.Errorf("unexpected path: %s", r.URL.Path)
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		sawAuth = r.Header.Get("Authorization")
		// Echo a structurally valid ChatResponse.
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(llm.ChatResponse{
			ID:    "chatcmpl-test",
			Model: "gpt-4o-mini",
			Choices: []llm.ChatChoice{{
				Index: 0,
				Message: llm.ChatMessage{
					Role:    "assistant",
					Content: `{"category":"接口","severity":"P1","confidence":0.92,"reason":"医保实时接口连续 4 次超时"}`,
				},
				FinishReason: "stop",
			}},
			Usage: &llm.ChatUsage{PromptTokens: 137, CompletionTokens: 28, TotalTokens: 165},
		})
	}))
	defer srv.Close()

	audit := &auditCapture{}
	gw := llm.New(srv.URL, "sk-test", "gpt-4o-mini", 5*time.Second, audit, newTestLogger(), "machine-A")

	cls, err := gw.Classify(context.Background(),
		"You classify HIS interface events.",
		"event: 医保实时接口 status=timeout latency=4200ms count=4",
	)
	if err != nil {
		t.Fatalf("Classify ok-path: unexpected error: %v", err)
	}
	if cls.Category != llm.CategoryInterface {
		t.Errorf("category: want %q got %q", llm.CategoryInterface, cls.Category)
	}
	if cls.Severity != llm.SeverityP1 {
		t.Errorf("severity: want P1 got %q", cls.Severity)
	}
	if cls.Confidence < 0.9 {
		t.Errorf("confidence: want >= 0.9 got %f", cls.Confidence)
	}
	if sawAuth != "Bearer sk-test" {
		t.Errorf("Authorization header: want Bearer sk-test got %q", sawAuth)
	}

	rows := audit.all()
	if len(rows) != 1 {
		t.Fatalf("audit rows: want 1 got %d", len(rows))
	}
	if rows[0].Outcome != "ok" {
		t.Errorf("audit outcome: want ok got %q", rows[0].Outcome)
	}
	if rows[0].PromptTokens != 137 {
		t.Errorf("audit prompt_tokens: want 137 got %d", rows[0].PromptTokens)
	}
	if rows[0].CompleteTokens != 28 {
		t.Errorf("audit completion_tokens: want 28 got %d", rows[0].CompleteTokens)
	}
	if rows[0].LatencyMS < 0 {
		t.Errorf("audit latency_ms: must be >= 0 got %d", rows[0].LatencyMS)
	}
	if rows[0].Category != llm.CategoryInterface {
		t.Errorf("audit category: want %q got %q", llm.CategoryInterface, rows[0].Category)
	}
}

// TestClassifyUnreachable points the gateway at 127.0.0.1:1 (always
// refused) and asserts the gateway returns a transport error tagged
// as unreachable — and writes an audit row with that exact outcome
// (the on-call must see "model bypassed" in the audit log).
//
// The base URL override uses an env var so the same scenario is
// reproducible from demo.sh / CI by setting HISOPS_LLM_BASE_URL.
func TestClassifyUnreachable(t *testing.T) {
	audit := &auditCapture{}
	gw := llm.New("http://127.0.0.1:1", "sk-test", "gpt-4o-mini", 1*time.Second, audit, newTestLogger(), "machine-A")

	cls, err := gw.Classify(context.Background(),
		"system",
		"event",
	)
	if err == nil {
		t.Fatalf("Classify against 127.0.0.1:1: expected error, got Classification=%+v", cls)
	}
	if !llm.IsUnreachable(err) {
		t.Errorf("expected IsUnreachable=true, got err=%v kind-tag=%q", err, llm.ErrReason(err))
	}
	if llm.IsTimeout(err) {
		t.Errorf("refused-on-port-1 must not be mis-classified as timeout")
	}
	if cls.Category != "" || cls.Severity != "" {
		t.Errorf("Classification on error must be zero value, got %+v", cls)
	}

	rows := audit.all()
	if len(rows) != 1 {
		t.Fatalf("audit rows: want 1 got %d", len(rows))
	}
	if rows[0].Outcome != "unreachable" {
		t.Errorf("audit outcome: want unreachable got %q", rows[0].Outcome)
	}
	if rows[0].Model != "gpt-4o-mini" {
		t.Errorf("audit model: want gpt-4o-mini got %q", rows[0].Model)
	}
}

// TestClassifyTimeout uses a httptest.Server that sleeps longer than
// the gateway's 500ms timeout. The call must return a timeout error
// and the audit row must reflect outcome=timeout (not unreachable —
// the model is up, just slow).
func TestClassifyTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Hold the connection open until the client times out OR a
		// short server-side safety timer fires. The safety timer
		// prevents httptest.NewServer.Close from blocking on the
		// handler goroutine — http.Client.Timeout cuts the client
		// side but does NOT propagate cancellation to the server.
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	}))
	defer srv.Close()

	audit := &auditCapture{}
	gw := llm.New(srv.URL, "sk-test", "gpt-4o-mini", 500*time.Millisecond, audit, newTestLogger(), "machine-A")

	start := time.Now()
	_, err := gw.Classify(context.Background(), "system", "event")
	elapsed := time.Since(start)
	if err == nil {
		t.Fatalf("expected timeout error, got nil")
	}
	if !llm.IsTimeout(err) {
		t.Errorf("expected IsTimeout=true, got err=%v reason=%q", err, llm.ErrReason(err))
	}
	if elapsed > 2*time.Second {
		t.Errorf("timeout should fire near the 500ms budget, took %s", elapsed)
	}
	rows := audit.all()
	if len(rows) != 1 {
		t.Fatalf("audit rows: want 1 got %d", len(rows))
	}
	if rows[0].Outcome != "timeout" {
		t.Errorf("audit outcome: want timeout got %q", rows[0].Outcome)
	}
}

// TestClassifyParseFail exercises a 200 OK reply with a malformed
// (non-JSON) message body. The gateway must surface a parse-fail
// error and never hand a half-parsed Classification back to the
// caller.
func TestClassifyParseFail(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		// Valid outer JSON, but the assistant message content is
		// NOT a JSON object — a model hallucination, or a
		// provider that ignored response_format.
		_, _ = w.Write([]byte(`{"id":"x","model":"gpt-4o-mini","choices":[{"index":0,"message":{"role":"assistant","content":"<html>not json</html>"},"finish_reason":"stop"}]}`))
	}))
	defer srv.Close()

	audit := &auditCapture{}
	gw := llm.New(srv.URL, "sk-test", "gpt-4o-mini", 5*time.Second, audit, newTestLogger(), "machine-A")

	cls, err := gw.Classify(context.Background(), "system", "event")
	if err == nil {
		t.Fatalf("expected parse-fail, got %+v", cls)
	}
	if !llm.IsParseFail(err) {
		t.Errorf("expected IsParseFail=true, got err=%v reason=%q", err, llm.ErrReason(err))
	}
	rows := audit.all()
	if len(rows) != 1 {
		t.Fatalf("audit rows: want 1 got %d", len(rows))
	}
	if rows[0].Outcome != "parse-fail" {
		t.Errorf("audit outcome: want parse-fail got %q", rows[0].Outcome)
	}
}

// TestClassifyHTTPError exercises a 401 reply (bad API key). The
// gateway must return *HTTPError, IsUnauthorized must be true, and
// the audit row must record status 401 so the on-call sees the
// misconfiguration without paging through the provider.
func TestClassifyHTTPError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"message":"invalid api key","type":"auth"}}`))
	}))
	defer srv.Close()

	audit := &auditCapture{}
	gw := llm.New(srv.URL, "sk-bad", "gpt-4o-mini", 5*time.Second, audit, newTestLogger(), "machine-A")

	_, err := gw.Classify(context.Background(), "system", "event")
	if err == nil {
		t.Fatalf("expected http-error, got nil")
	}
	if !llm.IsHTTPError(err) {
		t.Errorf("expected IsHTTPError=true, got err=%v", err)
	}
	if !llm.IsUnauthorized(err) {
		t.Errorf("expected IsUnauthorized=true, got err=%v", err)
	}
	if got := llm.ErrReason(err); got != "http-401" {
		t.Errorf("ErrReason: want http-401 got %q", got)
	}
	rows := audit.all()
	if len(rows) != 1 {
		t.Fatalf("audit rows: want 1 got %d", len(rows))
	}
	if rows[0].Outcome != "http-error" {
		t.Errorf("audit outcome: want http-error got %q", rows[0].Outcome)
	}
}

// TestClassifyConfigMissing asserts that an empty base URL returns
// ErrConfigMissing without ever dialing the network.
func TestClassifyConfigMissing(t *testing.T) {
	audit := &auditCapture{}
	gw := llm.New("", "sk-test", "gpt-4o-mini", 5*time.Second, audit, newTestLogger(), "machine-A")

	_, err := gw.Classify(context.Background(), "system", "event")
	if err == nil {
		t.Fatalf("expected ErrConfigMissing, got nil")
	}
	if !llm.IsConfigMissing(err) {
		t.Errorf("expected IsConfigMissing=true, got err=%v", err)
	}
	rows := audit.all()
	if len(rows) != 1 {
		t.Fatalf("audit rows: want 1 got %d", len(rows))
	}
	if rows[0].Outcome != "config-missing" {
		t.Errorf("audit outcome: want config-missing got %q", rows[0].Outcome)
	}
}

// TestClassifyNormalize exercises the closed-vocabulary guards in
// Classification.Normalize. Garbage in (lowercase p2, free-text
// category, confidence 1.4) must come out canonical so the
// ticket.intake switch on category is never surprised.
func TestClassifyNormalize(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"x","model":"gpt-4o-mini","choices":[{"index":0,"message":{"role":"assistant","content":"{\"category\":\"lis\",\"severity\":\"p2\",\"confidence\":1.4,\"reason\":\"x\"}"},"finish_reason":"stop"}]}`))
	}))
	defer srv.Close()

	audit := &auditCapture{}
	gw := llm.New(srv.URL, "sk-test", "gpt-4o-mini", 5*time.Second, audit, newTestLogger(), "machine-A")

	cls, err := gw.Classify(context.Background(), "system", "event")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cls.Category != llm.CategoryLIS {
		t.Errorf("category: want LIS got %q", cls.Category)
	}
	if cls.Severity != llm.SeverityP2 {
		t.Errorf("severity: want P2 got %q", cls.Severity)
	}
	if cls.Confidence != 1.0 {
		t.Errorf("confidence: want clamped 1.0 got %f", cls.Confidence)
	}
}

// TestUnreachableFromEnv mirrors the demo.sh / CI override: when
// HISOPS_LLM_BASE_URL points at a refused port, the gateway used by
// the main path behaves the same as the in-process test. This is the
// "boot with model offline" path that ops uses during incident
// response.
func TestUnreachableFromEnv(t *testing.T) {
	t.Setenv("HISOPS_LLM_BASE_URL", "http://127.0.0.1:1")
	t.Setenv("HISOPS_LLM_API_KEY", "sk-redacted")
	t.Setenv("HISOPS_LLM_MODEL", "gpt-4o-mini")
	_ = os.Setenv("HISOPS_LLM_BASE_URL", "http://127.0.0.1:1")
	defer os.Unsetenv("HISOPS_LLM_BASE_URL")

	audit := &auditCapture{}
	// Build the gateway directly with the env-derived values; the
	// config package is exercised elsewhere, here we only care that
	// the LLM client honours the override.
	gw := llm.New(os.Getenv("HISOPS_LLM_BASE_URL"), os.Getenv("HISOPS_LLM_API_KEY"), os.Getenv("HISOPS_LLM_MODEL"),
		1*time.Second, audit, newTestLogger(), "machine-A")

	_, err := gw.Classify(context.Background(), "system", "event")
	if err == nil {
		t.Fatal("expected error against env-overridden base URL")
	}
	if !llm.IsUnreachable(err) {
		t.Errorf("expected IsUnreachable=true from env override, got err=%v reason=%q", err, llm.ErrReason(err))
	}
}

// TestNoDBWritesOnUnreachable is a guard against a future caller
// "helpfully" persisting the zero-value Classification that comes
// back alongside an unreachable error. The test does NOT open a
// store; it asserts the gateway returns an empty Classification
// (not a partial) and the caller is on the hook to use the rules
// fallback. If a future change starts writing anything on error,
// this test will catch it by inspecting the audit row only — the
// only side effect Classify is allowed to have.
func TestNoDBWritesOnUnreachable(t *testing.T) {
	audit := &auditCapture{}
	gw := llm.New("http://127.0.0.1:1", "sk-test", "gpt-4o-mini", 1*time.Second, audit, newTestLogger(), "machine-A")

	cls, err := gw.Classify(context.Background(), "system", "event")
	if err == nil {
		t.Fatal("expected error")
	}
	// Zero-value guards: no category, no severity, no confidence.
	if cls.Category != "" || cls.Severity != "" || cls.Confidence != 0 {
		t.Errorf("Classification on error must be zero value, got %+v", cls)
	}
	// Audit row exists with the correct outcome.
	rows := audit.all()
	if len(rows) != 1 || rows[0].Outcome != "unreachable" {
		t.Errorf("audit row must record unreachable outcome, got %+v", rows)
	}
	// Audit row Category/Severity must be empty (no leaked state).
	if rows[0].Category != "" || rows[0].Severity != "" {
		t.Errorf("audit row on error must not carry category/severity, got %+v", rows[0])
	}
}

// TestAuditSinkNilSafe verifies that a nil AuditSink is allowed —
// the gateway must not panic and must still return the structured
// error so the caller can branch on IsUnreachable / IsTimeout. This
// matches the spec footnote that audit is best-effort.
func TestAuditSinkNilSafe(t *testing.T) {
	gw := llm.New("http://127.0.0.1:1", "sk-test", "gpt-4o-mini", 1*time.Second, nil, newTestLogger(), "machine-A")
	_, err := gw.Classify(context.Background(), "system", "event")
	if err == nil {
		t.Fatal("expected error against refused port")
	}
	if !llm.IsUnreachable(err) {
		t.Errorf("expected IsUnreachable=true, got err=%v reason=%q", err, llm.ErrReason(err))
	}
}
