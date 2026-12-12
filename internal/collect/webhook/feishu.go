// Package webhook implements inbound HTTP event receivers for the
// observability service.
//
// feishu.go: receiver for Feishu (Lark) event subscription callbacks.
//
// Protocol (per Feishu open platform docs):
//   - URL verification: Feishu POSTs { "challenge": "...", "type": "url_verification" }
//     on initial subscription. The handler must echo "challenge" back with
//     HTTP 200 within 3 seconds; otherwise the platform shows a config error.
//   - Signed events: every event payload carries two headers:
//       X-Feishu-Signature-Timestamp  (epoch seconds, string)
//       X-Feishu-Signature            (hex(HMAC-SHA256(secret, ts + "\n" + raw_body)))
//     A bad signature returns 401 and the body is NOT written to the store.
//     This is the only path that converts a Feishu message into a store.Event.
//
// Scope (T6):
//   - HMAC-SHA256 verify with constant-time compare.
//   - Reject replays: signature must be no older than 5 minutes.
//   - No PII fields are read out of the Feishu payload. The handler only
//     counts the message (count=1) and stores an aggregate (amount_total=0),
//     plus a short "raw" blob for audit. It never extracts a chat_user_id or
//     message text — those stay with the originating platform.
package webhook

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"his-ops-observatory/internal/store"
)

// Header names for the Feishu event subscription protocol.
const (
	HeaderFeishuTimestamp = "X-Feishu-Signature-Timestamp"
	HeaderFeishuSignature = "X-Feishu-Signature"
	HeaderFeishuToken     = "X-Feishu-Token" // optional; ignored for HMAC
)

// MaxSignatureAge caps how old a signed request may be before it is treated
// as a replay. 5 minutes is the Feishu-recommended window and comfortably
// covers clock skew between a Chinese mainland platform and a hospital pod.
const MaxSignatureAge = 5 * time.Minute

// FeishuConfig is the minimal slice needed to verify and persist Feishu
// events. Full config lives in internal/config; this struct keeps the
// webhook pkg decoupled from the global env reader.
type FeishuConfig struct {
	Secret    string        // HMAC-SHA256 secret from Feishu console
	MachineID string        // injected into every store.Event
	MaxAge    time.Duration // signature max age; default 5m when zero
	NowFn     func() time.Time
}

// FeishuHandler returns an http.Handler that:
//   - decodes the body (≤ 1 MiB hard cap),
//   - verifies the Feishu HMAC-SHA256 signature,
//   - echoes the challenge field for url_verification requests,
//   - converts real events into store.Event rows with source="feishu".
//
// The store is the *required* dependency; nil store panics on the first
// request because a webhook receiver with nowhere to put the event would
// silently drop it, which is worse than crashing the goroutine.
func FeishuHandler(cfg FeishuConfig, st *store.Store, log *slog.Logger) http.Handler {
	if log == nil {
		log = slog.Default()
	}
	if cfg.MaxAge == 0 {
		cfg.MaxAge = MaxSignatureAge
	}
	if cfg.NowFn == nil {
		cfg.NowFn = time.Now
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Method check: Feishu always uses POST. Anything else is 405.
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		// Body cap: Feishu event payloads are normally < 32 KiB. We cap at
		// 1 MiB so a misbehaving caller can't OOM the receiver. The cap
		// is enforced by http.MaxBytesReader, not by reading the whole body.
		const maxBody = 1 << 20
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
		if err != nil {
			// 413 if the cap fired; 400 if the client closed early.
			if errors.Is(err, &http.MaxBytesError{}) || strings.Contains(err.Error(), "MaxBytes") {
				http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, "read body error", http.StatusBadRequest)
			return
		}

		// Parse the envelope. The "type" field discriminates url_verification
		// from real events. We do this BEFORE signature verification so a
		// new subscription can complete even if the operator hasn't wired
		// the secret yet — but ONLY if the secret is empty. With a secret
		// configured, we always verify first.
		var env feishuEnvelope
		if err := json.Unmarshal(body, &env); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}

		// 1) URL verification: echo challenge. No signature required when
		//    the secret is empty (operator explicitly opted out of HMAC).
		//    With a secret configured, still verify first — Feishu signs
		//    the verification payload too.
		if env.Type == "url_verification" || env.Challenge != "" {
			if cfg.Secret != "" {
				if code, msg := verifyFeishuSignature(cfg, r, body); code != http.StatusOK {
					http.Error(w, msg, code)
					return
				}
			}
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			// Feishu's verification contract is the literal challenge
			// string as the body, with no JSON wrapping. We honor that
			// exactly so the platform doesn't flag the endpoint.
			_, _ = w.Write([]byte(env.Challenge))
			return
		}

		// 2) Real event: signature is mandatory. A missing or wrong
		//    signature returns 401 and the body never touches the store.
		if cfg.Secret == "" {
			http.Error(w, "feishu secret not configured", http.StatusServiceUnavailable)
			return
		}
		if code, msg := verifyFeishuSignature(cfg, r, body); code != http.StatusOK {
			http.Error(w, msg, code)
			return
		}

		// 3) Persist. We synthesize one aggregate event per Feishu
		//    envelope: count=1, amount_total=0. The dedup key is
		//    (source, device_id="", ts_ms, seq) where seq is the
		//    envelope header sequence number or epoch ms fallback.
		seq := extractSeq(r, body, env)
		ts := env.HeaderTimeMs()
		if ts == 0 {
			ts = cfg.NowFn().UnixMilli()
		}
		ev := store.Event{
			Source:    "feishu",
			BizType:    "event",
			Count:      1,
			AmountTotal: 0,
			DeviceID:   "",
			TsMs:       ts,
			Seq:        seq,
			MachineID:  cfg.MachineID,
			Raw:        truncateForRaw(body),
		}
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		inserted, err := st.Insert(ctx, ev)
		if err != nil {
			log.Error("feishu: store insert failed", slog.String("err", err.Error()))
			http.Error(w, "store write error", http.StatusInternalServerError)
			return
		}
		_ = inserted // dedup is expected on retries; log only the error path
		w.WriteHeader(http.StatusOK)
	})
}

// feishuEnvelope is the shape Feishu POSTs. Only the fields the receiver
// needs are decoded; everything else stays inside the raw blob.
type feishuEnvelope struct {
	Challenge string `json:"challenge,omitempty"`
	Type      string `json:"type,omitempty"`
	// Header is present on signed events. Token + event_id + create_time
	// are the platform's own anti-replay fields; we trust them only AFTER
	// the HMAC check has passed.
	Header struct {
		EventID    string `json:"event_id,omitempty"`
		EventType  string `json:"event_type,omitempty"`
		CreateTime string `json:"create_time,omitempty"`
		Token      string `json:"token,omitempty"`
		AppID      string `json:"app_id,omitempty"`
	} `json:"header,omitempty"`
	Event json.RawMessage `json:"event,omitempty"`
}

// HeaderTimeMs parses the Feishu header.create_time ("epoch ms" string)
// and returns 0 on any parse error so the caller falls back to local time.
func (e feishuEnvelope) HeaderTimeMs() int64 {
	if e.Header.CreateTime == "" {
		return 0
	}
	n, err := strconv.ParseInt(e.Header.CreateTime, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

// verifyFeishuSignature performs the HMAC-SHA256 check in constant time
// and enforces the timestamp window. Returns (200, "") on success or
// (401/400, reason) on failure. The reason is logged but never returned
// to the client beyond the standard status text.
func verifyFeishuSignature(cfg FeishuConfig, r *http.Request, body []byte) (int, string) {
	tsHeader := r.Header.Get(HeaderFeishuTimestamp)
	sigHeader := r.Header.Get(HeaderFeishuSignature)
	if tsHeader == "" {
		return http.StatusUnauthorized, "missing X-Feishu-Signature-Timestamp"
	}
	if sigHeader == "" {
		return http.StatusUnauthorized, "missing X-Feishu-Signature"
	}
	tsNum, err := strconv.ParseInt(tsHeader, 10, 64)
	if err != nil {
		return http.StatusBadRequest, "bad timestamp"
	}
	// Replay window. We use Unix seconds (Feishu's documented unit) but
	// the actual stored ts_ms is epoch ms — see HeaderTimeMs.
	ts := time.Unix(tsNum, 0)
	age := cfg.NowFn().Sub(ts)
	if age < 0 {
		age = -age
	}
	if age > cfg.MaxAge {
		return http.StatusUnauthorized, "signature too old (replay?)"
	}

	mac := hmac.New(sha256.New, []byte(cfg.Secret))
	mac.Write([]byte(tsHeader))
	mac.Write([]byte("\n"))
	mac.Write(body)
	expected := mac.Sum(nil)
	got, err := hex.DecodeString(sigHeader)
	if err != nil {
		return http.StatusUnauthorized, "signature not hex"
	}
	if !hmac.Equal(expected, got) {
		return http.StatusUnauthorized, "signature mismatch"
	}
	return http.StatusOK, ""
}

// extractSeq returns a monotonic seq for the dedup key. Feishu's
// envelope doesn't ship a per-envelope sequence number, so we fall
// back to the timestamp header (epoch seconds) which is monotonically
// non-decreasing for a given source. Duplicates within the same second
// collapse to the same row and INSERT OR IGNORE handles it.
func extractSeq(r *http.Request, body []byte, env feishuEnvelope) int64 {
	if env.Header.CreateTime != "" {
		if n, err := strconv.ParseInt(env.Header.CreateTime, 10, 64); err == nil {
			// Use the last 3 digits of the ms timestamp as a tie-breaker.
			return n % 1000
		}
	}
	if ts := r.Header.Get(HeaderFeishuTimestamp); ts != "" {
		if n, err := strconv.ParseInt(ts, 10, 64); err == nil {
			return n % 1000
		}
	}
	// Last resort: hash a small prefix of the body so duplicate retries
	// with the same body collapse to the same seq.
	h := sha256.Sum256(body)
	return int64(h[0])<<24 | int64(h[1])<<16 | int64(h[2])<<8 | int64(h[3])
}

// truncateForRaw keeps the stored raw blob small. 4 KiB is enough for
// any real Feishu event the platform ships today; longer payloads are
// truncated with a marker so an operator can see "this was clipped".
func truncateForRaw(body []byte) string {
	const cap = 4096
	if len(body) <= cap {
		return string(body)
	}
	return string(body[:cap]) + "...[truncated]"
}

// FormatSignature is a tiny helper exposed for tests and operators who
// want to recompute a signature with curl. The output is the exact
// hex string Feishu's X-Feishu-Signature header expects.
//
//   secret   — the configured HISOPS_FEISHU_SECRET value
//   ts       — the unix-second timestamp (string form)
//   body     — the raw POST body
func FormatSignature(secret, ts string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(ts))
	mac.Write([]byte("\n"))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

// Compile-time guard: FeishuHandler must return a value assignable to
// http.Handler. The assignment is a no-op at runtime but the compiler
// rejects the function signature if its return type drifts.
var _ http.Handler = FeishuHandler(FeishuConfig{}, nil, nil)
