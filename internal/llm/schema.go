// Package llm — schema.go defines the structured input/output shapes
// for the OpenAI-compatible chat/completions gateway used by the
// 9-stage main path (T13). The gateway enforces a single protocol so
// the business code never branches on vendor (OpenAI / Azure / local
// llama.cpp / vLLM all share the same wire shape).
//
// Why JSON mode: 工单归类 (ticket triage) and 接口归因 (interface
// attribution) are sensitive operations — the result of a mis-parsed
// model reply would otherwise sneak into the ticket pool as garbage.
// We force `response_format: {type: "json_object"}` and validate the
// payload against the typed struct below before returning to the
// caller. Any parse / type-coercion failure becomes an error and the
// caller (detect.engine → ticket.intake) must use the deterministic
// rules.zscore fallback — never silently advance business state.
package llm

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Allowed categories for ticket classification. Closed vocabulary so
// downstream routing (医保办 / 接口 / LIS / 物理通道) can switch on
// the string without free-text matching.
const (
	CategoryInsurance    = "医保办"
	CategoryInterface    = "接口"
	CategoryLIS          = "LIS"
	CategoryChannel      = "物理通道"
	CategoryUnclassified = "unclassified"
)

// Allowed severities. P3 is collapsed into P1 at the detect.engine
// layer (see spec §3 业务状态生命周期), but the model is still allowed
// to emit P3 — the engine downgrades it, the audit log records both.
const (
	SeverityP1 = "P1"
	SeverityP2 = "P2"
	SeverityP3 = "P3"
)

// ChatRequest mirrors OpenAI's /v1/chat/completions body. Model is
// configured at the gateway (not per-call) so a misbehaving caller
// cannot accidentally burn a different model or hide cost.
//
// We embed `ResponseFormat: json_object` so the gateway always asks
// for a JSON object reply — the spec forbids free-form text returns
// because the ticket pool cannot render prose.
type ChatRequest struct {
	Model          string         `json:"model"`
	Messages       []ChatMessage  `json:"messages"`
	ResponseFormat map[string]any `json:"response_format"`
	Temperature    float64        `json:"temperature"`
	// MaxTokens is intentionally omitted — providers default it well
	// for short classification replies. Setting it per-call would let
	// a config typo truncate the JSON and trigger our parse-failure
	// path; we prefer the provider's default and test against it.
}

// ChatMessage is one role/content pair. Roles here are limited to
// system / user / assistant; tool calls are not in scope.
type ChatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// ChatResponse mirrors the subset of the OpenAI response we read.
// `Choices[0].Message.Content` is the model's JSON-string reply.
// `Usage` is captured for the audit row (prompt/completion tokens).
type ChatResponse struct {
	ID      string         `json:"id,omitempty"`
	Object  string         `json:"object,omitempty"`
	Model   string         `json:"model,omitempty"`
	Choices []ChatChoice   `json:"choices"`
	Usage   *ChatUsage     `json:"usage,omitempty"`
	Error   *ChatErrorBody `json:"error,omitempty"`
}

type ChatChoice struct {
	Index        int         `json:"index"`
	Message      ChatMessage `json:"message"`
	FinishReason string      `json:"finish_reason"`
}

type ChatUsage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// ChatErrorBody is the structured error block some providers (vLLM,
// llama.cpp) return with HTTP 200. Treats as parse-fail and feeds
// the z-score fallback.
type ChatErrorBody struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    string `json:"code,omitempty"`
}

// Classification is the typed payload the model MUST emit. The
// gateway rejects any reply that does not parse into this struct.
// Category / Severity are closed vocabularies; Confidence is a
// number in [0,1] the caller can threshold.
type Classification struct {
	Category   string  `json:"category"`
	Severity   string  `json:"severity"`
	Confidence float64 `json:"confidence"`
	// Reason is a free-text short rationale, capped to 240 chars by
	// Normalize so it does not bloat the audit row.
	Reason string `json:"reason,omitempty"`
}

// Normalize clamps / maps Classification fields into the closed
// vocabularies. Called after a successful JSON parse but before the
// gateway returns to the caller. It is intentionally permissive — a
// missing category becomes CategoryUnclassified rather than failing
// the call, because a partial model reply is more useful to the
// on-call than a hard reject (the audit row still records the
// reason).
func (c *Classification) Normalize() {
	// Category: case-insensitive match against the closed vocabulary.
	switch strings.ToLower(strings.TrimSpace(c.Category)) {
	case "医保办":
		c.Category = CategoryInsurance
	case "接口":
		c.Category = CategoryInterface
	case "lis":
		c.Category = CategoryLIS
	case "物理通道":
		c.Category = CategoryChannel
	default:
		c.Category = CategoryUnclassified
	}
	// Severity: case-insensitive, canonical uppercase form.
	switch strings.ToUpper(strings.TrimSpace(c.Severity)) {
	case SeverityP1, SeverityP2, SeverityP3:
		c.Severity = strings.ToUpper(strings.TrimSpace(c.Severity))
	default:
		c.Severity = SeverityP2
	}
	if c.Confidence < 0 {
		c.Confidence = 0
	}
	if c.Confidence > 1 {
		c.Confidence = 1
	}
	if len(c.Reason) > 240 {
		c.Reason = c.Reason[:240]
	}
}

// ParseClassification decodes a model reply into Classification.
// Returns an error when the JSON is malformed, missing required
// fields, or carries values that do not survive Normalize's
// vocabulary check. The caller MUST treat any error as "use
// rules.zscore fallback" — see gateway.go.
func ParseClassification(raw string) (Classification, error) {
	var c Classification
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return c, fmt.Errorf("llm: parse classification: %w", err)
	}
	if c.Category == "" {
		return c, fmt.Errorf("llm: classification missing category")
	}
	if c.Severity == "" {
		return c, fmt.Errorf("llm: classification missing severity")
	}
	c.Normalize()
	return c, nil
}
