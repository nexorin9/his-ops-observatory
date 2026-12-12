// Package llm — gateway.go is the single OpenAI-compatible HTTP
// gateway used by the 9-stage main path (T13).
//
// Wire shape:
//
//	POST {base_url}/chat/completions
//	Authorization: Bearer {api_key}
//	Body: ChatRequest (response_format: json_object)
//
// Hard rules (per spec §6 / round_017 task 13):
//
//   - timeout default 10s, configurable via HISOPS_LLM_TIMEOUT
//   - 0 internal retries (avoids hallucination chains when the model
//     is flaky — the spec says one call, one answer, fall back to
//     detect.rules z-score on any error)
//   - structured input (schema.go) and structured output
//     (Classification) are both required; free-form text is rejected
//   - audit row written on EVERY call (success AND failure) with
//     model, prompt_tokens, completion_tokens, latency_ms so the
//     on-call can grep /api/admin/audit and see exactly when the
//     model misbehaved
//   - secrets (api_key) are NEVER logged; only the field name
//     "HISOPS_LLM_API_KEY" surfaces in audit / log lines
package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

// AuditSink is the minimal contract gateway.go needs from the audit
// package. The real *audit.Writer satisfies this; tests inject a
// buffer-backed fake. Keeping the contract narrow lets gateway.go
// stay free of any direct dependency on internal/audit.
type AuditSink interface {
	WriteLLMCall(CallMeta) error
}

// CallMeta is the audit row schema for a single LLM call. It is
// deliberately flat — the audit log is grep-first, not a query DB.
type CallMeta struct {
	// Timestamp is set inside WriteLLMCall (or injected by tests
	// via the audit sink's SetClock hook) so the gateway code
	// stays clock-agnostic.
	MachineID     string
	Outcome       string // "ok" | "unreachable" | "timeout" | "parse-fail" | "http-error" | "config-missing"
	Model         string
	BaseURL       string // host only; never the api_key
	PromptTokens  int
	CompleteTokens int
	LatencyMS     int64
	ErrReason     string // short tag, never the raw secret
	Category      string // populated on Outcome=ok only
	Severity      string // populated on Outcome=ok only
	Confidence    float64
}

// Gateway is the single LLM client used by the detect.engine and
// ticket.intake paths. Construct it once at boot via New and pass
// it down. It is safe for concurrent use; the underlying http.Client
// has its own connection pool.
type Gateway struct {
	BaseURL   string
	APIKey    string // never logged; only the field name surfaces
	Model     string
	Timeout   time.Duration
	HTTP      *http.Client
	Audit     AuditSink
	Logger    *slog.Logger
	MachineID string
}

// New builds a Gateway with sensible defaults. The audit sink is
// optional; nil is allowed and silently skips audit writes (used in
// the test harness and in the `--probe-mode=1` smoke boot where
// audit log files would just be noise).
func New(baseURL, apiKey, model string, timeout time.Duration, auditSink AuditSink, logger *slog.Logger, machineID string) *Gateway {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Gateway{
		BaseURL:   strings.TrimRight(baseURL, "/"),
		APIKey:    apiKey,
		Model:     model,
		Timeout:   timeout,
		HTTP:      &http.Client{Timeout: timeout},
		Audit:     auditSink,
		Logger:    logger,
		MachineID: machineID,
	}
}

// Classify sends one chat/completions call asking the model to
// classify a business event (工单 / 接口 / 物理通道). The function
// always returns either a typed Classification on success OR an
// error that the caller MUST inspect with IsUnreachable / IsParseFail
// before deciding to fall back to detect.rules z-score.
//
// Hard rules (spec §6):
//
//   - no internal retries
//   - JSON mode is forced; free-form replies fail
//   - 10s default timeout
//   - audit row written on every call
func (g *Gateway) Classify(ctx context.Context, systemPrompt, userPrompt string) (Classification, error) {
	if g == nil {
		return Classification{}, fmt.Errorf("llm: gateway is nil")
	}
	if g.BaseURL == "" {
		_ = g.audit(CallMeta{Outcome: "config-missing", ErrReason: "HISOPS_LLM_BASE_URL empty"})
		return Classification{}, ErrConfigMissing
	}
	if g.Model == "" {
		_ = g.audit(CallMeta{Outcome: "config-missing", ErrReason: "HISOPS_LLM_MODEL empty"})
		return Classification{}, ErrConfigMissing
	}

	start := time.Now()
	req := ChatRequest{
		Model: g.Model,
		Messages: []ChatMessage{
			{Role: "system", Content: systemPrompt},
			{Role: "user", Content: userPrompt},
		},
		ResponseFormat: map[string]any{"type": "json_object"},
		Temperature:    0.0,
	}
	body, err := json.Marshal(req)
	if err != nil {
		_ = g.audit(CallMeta{Outcome: "config-missing", ErrReason: "marshal request", LatencyMS: ms(start)})
		return Classification{}, fmt.Errorf("llm: marshal request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, g.BaseURL+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		_ = g.audit(CallMeta{Outcome: "config-missing", ErrReason: "build request", LatencyMS: ms(start)})
		return Classification{}, fmt.Errorf("llm: build request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if g.APIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+g.APIKey)
	}

	resp, err := g.HTTP.Do(httpReq)
	latency := ms(start)
	if err != nil {
		outcome := "unreachable"
		if IsTimeout(err) {
			outcome = "timeout"
		}
		_ = g.audit(CallMeta{
			Outcome:   outcome,
			Model:     g.Model,
			BaseURL:   hostOf(g.BaseURL),
			LatencyMS: latency,
			ErrReason: shortErr(err),
		})
		g.Logger.Warn("llm call failed",
			slog.String("outcome", outcome),
			slog.String("model", g.Model),
			slog.String("base_url", hostOf(g.BaseURL)),
			slog.Int64("latency_ms", latency),
		)
		return Classification{}, classifyTransportErr(err)
	}
	defer resp.Body.Close()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20)) // 1 MiB cap
	if readErr != nil {
		_ = g.audit(CallMeta{Outcome: "http-error", Model: g.Model, BaseURL: hostOf(g.BaseURL), LatencyMS: latency, ErrReason: shortErr(readErr)})
		return Classification{}, fmt.Errorf("llm: read body: %w", readErr)
	}

	if resp.StatusCode >= 400 {
		outcome := "http-error"
		_ = g.audit(CallMeta{
			Outcome:   outcome,
			Model:     g.Model,
			BaseURL:   hostOf(g.BaseURL),
			LatencyMS: latency,
			ErrReason: fmt.Sprintf("status %d", resp.StatusCode),
		})
		return Classification{}, &HTTPError{Status: resp.StatusCode, Body: trim(string(raw), 240)}
	}

	var chatResp ChatResponse
	if err := json.Unmarshal(raw, &chatResp); err != nil {
		_ = g.audit(CallMeta{Outcome: "parse-fail", Model: g.Model, BaseURL: hostOf(g.BaseURL), LatencyMS: latency, ErrReason: shortErr(err)})
		return Classification{}, fmt.Errorf("llm: parse chat response: %w", err)
	}

	// Some providers (vLLM, llama.cpp) embed an `error` field on a
	// 200 response. Treat that as parse-fail so the caller falls
	// back to z-score.
	if chatResp.Error != nil && chatResp.Error.Message != "" {
		_ = g.audit(CallMeta{Outcome: "parse-fail", Model: g.Model, BaseURL: hostOf(g.BaseURL), LatencyMS: latency, ErrReason: chatResp.Error.Message})
		return Classification{}, fmt.Errorf("llm: provider error: %s", chatResp.Error.Message)
	}

	if len(chatResp.Choices) == 0 {
		_ = g.audit(CallMeta{Outcome: "parse-fail", Model: g.Model, BaseURL: hostOf(g.BaseURL), LatencyMS: latency, ErrReason: "no choices"})
		return Classification{}, fmt.Errorf("llm: empty choices")
	}

	cls, err := ParseClassification(chatResp.Choices[0].Message.Content)
	if err != nil {
		_ = g.audit(CallMeta{Outcome: "parse-fail", Model: g.Model, BaseURL: hostOf(g.BaseURL), LatencyMS: latency, ErrReason: shortErr(err)})
		return Classification{}, err
	}

	promptTok, completeTok := 0, 0
	if chatResp.Usage != nil {
		promptTok = chatResp.Usage.PromptTokens
		completeTok = chatResp.Usage.CompletionTokens
	}
	_ = g.audit(CallMeta{
		Outcome:       "ok",
		Model:         g.Model,
		BaseURL:       hostOf(g.BaseURL),
		PromptTokens:  promptTok,
		CompleteTokens: completeTok,
		LatencyMS:     latency,
		Category:      cls.Category,
		Severity:      cls.Severity,
		Confidence:    cls.Confidence,
	})
	return cls, nil
}

// audit centralizes the audit-write so every code path above has one
// call-site. Returns whatever the sink returns so callers can decide
// to log (but never re-fail on audit write — losing an audit row
// must not undo a successful model call).
func (g *Gateway) audit(meta CallMeta) error {
	if g.Audit == nil {
		return nil
	}
	if meta.MachineID == "" {
		meta.MachineID = g.MachineID
	}
	if meta.Model == "" {
		meta.Model = g.Model
	}
	if meta.BaseURL == "" && g.BaseURL != "" {
		meta.BaseURL = hostOf(g.BaseURL)
	}
	return g.Audit.WriteLLMCall(meta)
}

// HTTPError is returned when the provider returns a non-2xx status.
// The body is trimmed to 240 chars so an over-long error page cannot
// bloat the audit row.
type HTTPError struct {
	Status int
	Body   string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("llm: http %d: %s", e.Status, e.Body)
}

// ms returns elapsed milliseconds since start as int64. Used in
// every audit row.
func ms(start time.Time) int64 {
	return time.Since(start).Milliseconds()
}

// hostOf strips path / query / secrets from a base URL for safe
// logging. The api_key is carried in a header (Authorization), not
// the URL, but a future caller may pass a base URL that embeds
// query creds — this helper hardens the audit log against that.
func hostOf(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	// quick path-only strip
	for i, r := range raw {
		if r == '/' && i > 0 && raw[i-1] == '/' {
			// hit scheme://, then keep scanning for the next /
			rest := raw[i+1:]
			slash := strings.Index(rest, "/")
			if slash < 0 {
				return raw
			}
			return raw[:i+1+slash]
		}
	}
	return raw
}

// shortErr trims an error string to a safe length for audit. We
// never log the raw error verbatim because providers occasionally
// echo credentials back inside error payloads.
func shortErr(err error) string {
	if err == nil {
		return ""
	}
	s := err.Error()
	s = strings.ReplaceAll(s, "\n", " ")
	if len(s) > 160 {
		s = s[:160]
	}
	return s
}

// trim truncates a string to n runes, appending no ellipsis (audit
// log readers prefer the truncated form to be obviously cut).
func trim(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
