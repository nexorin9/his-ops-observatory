// Package llm — fallback.go defines the error vocabulary the gateway
// returns and the helper the caller (detect.engine / ticket.intake)
// uses to decide "fall back to rules.zscore". Crucially, this file
// owns the BOUNDARY between model and rules: nothing in the caller is
// allowed to advance ticket state on a non-nil error from Classify.
//
// Boundary contract (spec §6 失败降级):
//
//   - HTTP unreachable / DNS failure  → IsUnreachable(err) == true
//   - HTTP timeout                    → IsTimeout(err) == true
//   - HTTP 4xx/5xx                    → IsHTTPError(err) == true
//   - JSON parse / type mismatch      → IsParseFail(err) == true
//   - missing config (no base_url)   → IsConfigMissing(err) == true
//
// The caller MUST check at least one of these helpers before treating
// a returned Classification as trustworthy. The pattern is:
//
//	cls, err := gw.Classify(ctx, system, user)
//	if err != nil {
//	    cls = rules.ZScoreFallback(event)  // never nil, never panics
//	    auditLogger.Write("model-fallback", errReason(err))
//	    return cls, nil                     // ticket state still advances
//	}
//	return cls, nil
//
// The error must NOT be silently swallowed; the audit row carries
// the reason (model, base_url, latency, err-tag) so the on-call can
// see exactly when the model was bypassed and why.
package llm

import (
	"context"
	"errors"
	"net"
	"strings"
	"syscall"
	"time"
)

// ErrConfigMissing is returned by Classify when HISOPS_LLM_BASE_URL
// or HISOPS_LLM_MODEL is empty. Distinct from network errors so the
// caller can log it once at boot and skip future calls without
// burning the timeout budget.
var ErrConfigMissing = errors.New("llm: config missing (HISOPS_LLM_BASE_URL or HISOPS_LLM_MODEL)")

// IsUnreachable reports whether err means the provider could not be
// reached at all (DNS, connection refused, no route to host). The
// caller uses this to log "model offline" without alarming; the
// rules.zscore fallback is the documented behaviour.
func IsUnreachable(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, syscall.ECONNREFUSED) {
		return true
	}
	if errors.Is(err, syscall.EHOSTUNREACH) {
		return true
	}
	if errors.Is(err, syscall.ENETUNREACH) {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	// net/http wraps connection-refused in a *url.Error whose Err
	// chain contains the syscall constant. The above errors.Is check
	// already covers that, but a bare string match is a useful
	// belt-and-braces for wrapped errors that lose the sentinel.
	s := err.Error()
	if strings.Contains(s, "connection refused") ||
		strings.Contains(s, "actively refused") || // Windows dial error wording
		strings.Contains(s, "no such host") ||
		strings.Contains(s, "no route to host") ||
		strings.Contains(s, "network is unreachable") {
		return true
	}
	return false
}

// IsTimeout reports whether err means the provider did not respond
// within the configured timeout. Distinct from IsUnreachable because
// the operational meaning differs (model slow vs model offline).
func IsTimeout(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	// http.Client wraps the timeout as a *url.Error whose Timeout()
	// method returns true. Use that for the http-Client-owned timeout
	// (we set client.Timeout = 10s in New()).
	type timeouter interface{ Timeout() bool }
	var t timeouter
	if errors.As(err, &t) && t.Timeout() {
		return true
	}
	s := err.Error()
	return strings.Contains(s, "Client.Timeout exceeded") ||
		strings.Contains(s, context.DeadlineExceeded.Error())
}

// IsHTTPError reports whether err is an HTTPError (provider returned
// 4xx/5xx with a structured body). The caller may want to surface
// 401/403 specifically (bad API key) — IsUnauthorized / IsForbidden
// provide that.
func IsHTTPError(err error) bool {
	if err == nil {
		return false
	}
	var he *HTTPError
	return errors.As(err, &he)
}

// IsParseFail reports whether err means the model returned a
// payload that could not be coerced into Classification. This is
// the LLM-hallucination guard: a model that emits free-form prose
// instead of JSON must NOT advance the ticket pool.
func IsParseFail(err error) bool {
	if err == nil {
		return false
	}
	if IsHTTPError(err) {
		return false
	}
	if IsUnreachable(err) {
		return false
	}
	if IsTimeout(err) {
		return false
	}
	if errors.Is(err, ErrConfigMissing) {
		return false
	}
	// Anything else from Classify is a parse / type failure: the
	// reply was either unparseable or the fields did not match the
	// closed vocabulary.
	return true
}

// IsConfigMissing reports whether err is the sentinel for missing
// HISOPS_LLM_BASE_URL / HISOPS_LLM_MODEL. Distinct from network
// errors so the boot path can log it once and skip future calls.
func IsConfigMissing(err error) bool {
	return errors.Is(err, ErrConfigMissing)
}

// IsUnauthorized reports whether err is an HTTP 401 (typically a
// bad / missing API key). The caller should log it loudly because
// model calls will never succeed until the key is fixed.
func IsUnauthorized(err error) bool {
	var he *HTTPError
	if errors.As(err, &he) {
		return he.Status == 401
	}
	return false
}

// IsForbidden reports whether err is an HTTP 403 (typically a model
// not on the account's allow-list). Like 401, this is a config
// issue the on-call must fix.
func IsForbidden(err error) bool {
	var he *HTTPError
	if errors.As(err, &he) {
		return he.Status == 403
	}
	return false
}

// ShouldFallback returns true for any non-nil err from Classify. The
// caller pattern is:
//
//	cls, err := gw.Classify(ctx, system, user)
//	if llm.ShouldFallback(err) {
//	    cls = rules.ZScoreFallback(event)
//	    // log + audit; never silently advance
//	}
func ShouldFallback(err error) bool { return err != nil }

// ErrReason returns a short, safe-to-log tag describing err. The
// audit row and the human-readable log both want a single short
// string ("unreachable" / "timeout" / "parse-fail" / "http-401" /
// "config-missing") rather than the full wrapped error chain.
func ErrReason(err error) string {
	if err == nil {
		return ""
	}
	if IsConfigMissing(err) {
		return "config-missing"
	}
	if IsUnauthorized(err) {
		return "http-401"
	}
	if IsForbidden(err) {
		return "http-403"
	}
	if IsHTTPError(err) {
		var he *HTTPError
		if errors.As(err, &he) {
			return "http-" + itoa(he.Status)
		}
		return "http-error"
	}
	if IsTimeout(err) {
		return "timeout"
	}
	if IsUnreachable(err) {
		return "unreachable"
	}
	if IsParseFail(err) {
		return "parse-fail"
	}
	return "error"
}

// itoa is a small allocation-free int→string. Avoids pulling
// strconv into the fallback helper when the value is in [100, 599].
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	if n < 0 {
		return "-" + itoa(-n)
	}
	var b [4]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

// classifyTransportErr maps a transport-layer error from http.Client
// to the most actionable sentinel. Order matters: timeout is checked
// before unreachable because http.Client.Timeout wraps the underlying
// syscall and a naive string match would also flag "refused" inside
// a longer message.
func classifyTransportErr(err error) error {
	if err == nil {
		return nil
	}
	if IsTimeout(err) {
		return &TransportError{Kind: "timeout", Cause: err}
	}
	if IsUnreachable(err) {
		return &TransportError{Kind: "unreachable", Cause: err}
	}
	return &TransportError{Kind: "transport", Cause: err}
}

// TransportError is returned by Classify for any non-HTTP transport
// failure. Kind is one of "timeout" / "unreachable" / "transport"
// (catch-all). Use the Is* helpers above to branch.
type TransportError struct {
	Kind  string
	Cause error
}

func (e *TransportError) Error() string {
	if e == nil || e.Cause == nil {
		return "llm: transport error"
	}
	return "llm: " + e.Kind + ": " + e.Cause.Error()
}

func (e *TransportError) Unwrap() error { return e.Cause }

// Compile-time guarantee that time.Duration is used (keep the import
// even if some helpers are simplified later — the type assertion in
// IsTimeout relies on time-related behaviour from net/http).
var _ = time.Second
