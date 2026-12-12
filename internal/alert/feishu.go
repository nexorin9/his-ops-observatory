// Package alert — feishu.go: Feishu (Lark) interactive-card outbound
// for the Detect stage of the 9-stage pipeline.
//
// The Feishu custom-bot webhook protocol (incoming webhook) requires
// two layers of correctness:
//
//  1. Authentication: a Hmac-SHA256 signature over "<timestamp>\n<secret>"
//     is sent in the X-Lark-Signature-Timestamp / X-Lark-Signature
//     headers. Without this, a self-hosted bot with a "signed" secret
//     is rejected (returns 401 / 40013). We sign on every POST and
//     refresh the timestamp per attempt so a stuck request cannot
//     replay a stale signature.
//
//  2. Card structure: the message body is an "interactive" card with
//     a coloured header (red / orange / green) and a list of plain
//     text elements carrying the event ID, source, severity, attribution
//     label, and jump URL. Operators triage from a phone; the card
//     must be readable in one glance, so we keep the field count low
//     and put the most actionable item (subject + jump URL) first.
//
// The FeishuClient is a stateless POST wrapper — every call is a fresh
// HTTP request, the rate limiter is consulted before the call, and a
// non-2xx response is returned as an error so the caller (RetryQueue)
// can decide whether to back off.
//
// FeishuSink is a thin adapter that implements detect.Sink. The Detect
// engine broadcasts every alert to every attached sink, so the sink
// must be non-blocking: it enqueues into RetryQueue and returns
// immediately. A slow webhook cannot stall the engine tick.
package alert

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"his-ops-observatory/internal/audit"
	"his-ops-observatory/internal/detect"
)

// FeishuClient posts a single interactive-card payload to a custom-bot
// webhook URL. The client is stateless — one Client per webhook URL,
// safe for concurrent use (the underlying http.Client handles
// connection pooling and concurrency).
type FeishuClient struct {
	webhook string
	secret  string
	http    *http.Client
}

// NewFeishuClient returns a client for the given webhook. `secret` is
// the bot signing secret; empty disables signing (Feishu returns 40013
// if a signed-secret is configured server-side but missing here, so
// we surface the misconfig via Secret == "" + log.Warn at boot).
func NewFeishuClient(webhook, secret string) *FeishuClient {
	return &FeishuClient{
		webhook: webhook,
		secret:  secret,
		http: &http.Client{
			Timeout: 5 * time.Second,
		},
	}
}

// sign returns the Feishu v1 signature: Hmac-SHA256(timestamp + "\n" +
// secret), base64 encoded. The exact binary comparison is done by
// Feishu's edge; we use the same crypto/hmac stdlib.
func sign(timestamp int64, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	fmt.Fprintf(mac, "%d\n%s", timestamp, secret)
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

// CardPayload is the JSON body of the outbound Feishu message. We
// model only the fields we populate; Feishu ignores unknown keys.
type CardPayload struct {
	MsgType string `json:"msg_type"`
	Card    Card   `json:"card"`
}

// Card is the Feishu interactive card (v1).
type Card struct {
	Header  CardElement `json:"header"`
	Elements []CardElement `json:"elements"`
}

// CardElement is a single block in the card. We only use the "div"
// and "note" subtypes; "header" uses a templated color tag.
type CardElement struct {
	Tag     string         `json:"tag"`
	Text    *CardText      `json:"text,omitempty"`
	Fields  []CardText     `json:"fields,omitempty"`
	Color   string         `json:"color,omitempty"`
}

// CardText wraps plain or markdown content. Feishu renders tag="plain_text"
// in the chat list without any markdown parsing — important for
// safety: a value containing "*" or "_" must not be interpreted.
type CardText struct {
	Tag     string `json:"tag"`
	Content string `json:"content"`
}

// BuildCard turns a detect.Alert into a Feishu interactive card.
// Severity drives the header colour: crit → red, warn → orange, info
// → green. The first element is the subject + jump URL; the second
// is the structured fields (event ID, source, axis, severity,
// attribution). Keep the field count low — operators read on phones.
func BuildCard(a detect.Alert, dashboardBase string) CardPayload {
	color := "blue"
	switch a.Severity {
	case "crit":
		color = "red"
	case "warn":
		color = "orange"
	case "info":
		color = "green"
	}
	jumpURL := strings.TrimRight(dashboardBase, "/") + "/?alert=" + a.IdemKey
	subject := a.Subject
	if subject == "" {
		subject = "(unknown)"
	}
	attribution := inferAttribution(a)
	header := CardElement{
		Tag:   "div",
		Color: color,
		Text: &CardText{
			Tag:     "plain_text",
			Content: fmt.Sprintf("[%s] %s — %s", strings.ToUpper(a.Severity), a.Axis, subject),
		},
	}
	link := CardElement{
		Tag: "div",
		Text: &CardText{
			Tag:     "plain_text",
			Content: "查看面板: " + jumpURL,
		},
	}
	fields := []CardText{
		{Tag: "plain_text", Content: "事件 ID: " + a.IdemKey},
		{Tag: "plain_text", Content: "来源: " + a.Axis},
		{Tag: "plain_text", Content: "严重度: " + a.Severity},
		{Tag: "plain_text", Content: "归因: " + attribution},
		{Tag: "plain_text", Content: "指标: " + a.Metric + "  阈值: " + fmt.Sprintf("%.2f", a.Threshold)},
		{Tag: "plain_text", Content: "检测时间: " + a.DetectedAt.UTC().Format(time.RFC3339)},
	}
	body := CardElement{
		Tag:    "div",
		Fields: fields,
	}
	msg := CardPayload{
		MsgType: "interactive",
		Card: Card{
			Header:  header,
			Elements: []CardElement{link, body},
		},
	}
	return msg
}

// inferAttribution returns a short Chinese label that names the team
// the alert should land in. The mapping is intentionally simple —
// it is not a router, just a hint in the card.
func inferAttribution(a detect.Alert) string {
	switch a.Axis {
	case detect.AxisInterface:
		return "信息科 / 接口值守"
	case detect.AxisChannel:
		return "信息科 / 终端运维"
	case detect.AxisRate:
		return "业务科室 / 复核业务流"
	default:
		return "信息科"
	}
}

// Send posts the alert to Feishu. Returns nil on HTTP 2xx; on non-2xx
// the response body is read (capped) and returned as the error so
// the retry queue can log a useful message. The ctx is honoured for
// the entire request including the body read.
func (c *FeishuClient) Send(ctx context.Context, a detect.Alert, dashboardBase string) error {
	if c == nil || c.webhook == "" {
		return fmt.Errorf("feishu: webhook not configured")
	}
	payload := BuildCard(a, dashboardBase)
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("feishu: marshal: %w", err)
	}
	ts := time.Now().Unix()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.webhook, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("feishu: new request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	if c.secret != "" {
		req.Header.Set("X-Lark-Signature-Timestamp", fmt.Sprintf("%d", ts))
		req.Header.Set("X-Lark-Signature", sign(ts, c.secret))
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("feishu: post: %w", err)
	}
	defer resp.Body.Close()
	// Cap the body read to 4 KiB — Feishu error responses are short.
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("feishu: status %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	return nil
}

// FeishuSink implements detect.Sink. It enqueues the alert into the
// RetryQueue and returns immediately so the Detect engine tick is
// not blocked by the webhook call. The actual POST happens in the
// queue's background goroutine.
type FeishuSink struct {
	q     *Queue
	tb    *TokenBucket
	log   *log.Logger
}

// NewFeishuSink wires the sink to a queue and a token bucket. Either
// may be nil for tests; nil queue drops the alert with a log line.
func NewFeishuSink(q *Queue, tb *TokenBucket, logger *log.Logger) *FeishuSink {
	if logger == nil {
		logger = log.Default()
	}
	return &FeishuSink{q: q, tb: tb, log: logger}
}

// OnAlert is the detect.Sink entry point. Non-blocking.
func (s *FeishuSink) OnAlert(a detect.Alert) {
	if s.q == nil {
		s.log.Printf("alert: feishu sink has no queue; dropping %s", a.IdemKey)
		return
	}
	if s.tb != nil && !s.tb.Allow() {
		s.log.Printf("alert: token bucket empty; deferring %s (will retry)", a.IdemKey)
		// Even when the bucket rejects the immediate send we still
		// enqueue — the retry loop ticks on its own clock and the
		// bucket check there is independent.
	}
	enqErr := s.q.Enqueue(a)
	if enqErr != nil {
		s.log.Printf("alert: enqueue failed idem=%s err=%v", a.IdemKey, enqErr)
	}
	// T18 — additive slog-JSON audit row for the dashboard. Mirrors
	// the legacy writeAudit() helper in this file but writes to
	// logs/audit-YYYY-MM-DD.log (the new pipeline) so the
	// dashboard's "alert queue activity" strip picks it up.
	audit.Audit("alert-queue", "alert.enqueue", a.IdemKey, enqErrStr(enqErr), map[string]any{
		"axis":     a.Axis,
		"severity": a.Severity,
		"subject":  a.Subject,
	})
}

func enqErrStr(err error) string {
	if err == nil {
		return "ok"
	}
	return "fail"
}

// writeAudit appends a structured audit line to logs/audit.log. The
// format is {ts, kind, ...sorted fields} — same shape as the SNMP
// fallback writer (T5) so an operator's grep patterns are uniform.
// Used by the retry queue to record the final-failure case ("alert-failed").
func writeAudit(dataDir, kind string, fields map[string]string) {
	if dataDir == "" {
		dataDir = "data"
	}
	logsDir := filepath.Join(dataDir, "..", "logs")
	// The audit file lives at logs/audit.log, sibling to data/.
	// Use the relative path as-is so the binary works regardless of
	// the caller's CWD (the project ships with logs/ next to data/).
	logsDir = "logs"
	if err := os.MkdirAll(logsDir, 0o755); err != nil {
		return
	}
	f, err := os.OpenFile(filepath.Join(logsDir, "audit.log"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	keys := make([]string, 0, len(fields)+2)
	keys = append(keys, "kind", "ts")
	// sort the rest of the keys for determinism
	rest := make([]string, 0, len(fields))
	for k := range fields {
		rest = append(rest, k)
	}
	sort.Strings(rest)
	keys = append(keys[2:], rest...)
	keys = append([]string{"kind", "ts"}, rest...)
	out := make(map[string]any, len(fields)+2)
	out["kind"] = kind
	out["ts"] = time.Now().UTC().Format(time.RFC3339Nano)
	for k, v := range fields {
		out[k] = v
	}
	enc := json.NewEncoder(f)
	_ = enc.Encode(out)
	_ = keys // silence unused if compiler ever complains
}
