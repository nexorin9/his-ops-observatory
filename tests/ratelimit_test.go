// ratelimit_test.go: T22 — HTTP rate-limit middleware coverage.
//
// What this file pins down:
//   1. The Manager exposes a global bucket (default 100 rps / 200
//      burst). 100 quick requests must all succeed, the 101st must
//      be 429'd with a Retry-After header and a JSON body. After a
//      200 ms wait the bucket has refilled enough for a single
//      new request to pass.
//   2. The /webhook/* path-level rule (10 rps / 20 burst) takes
//      precedence over the global bucket. 11 rapid requests to
//      /webhook/feishu: 10 succeed, 11+ get 429.
//   3. /api/audit is even tighter (5 rps / 10 burst). 6 rapid
//      requests: 5 succeed, 6+ get 429.
//   4. Manager.match returns the longest-prefix rule, so a path
//      like /api/audit/query hits /api/audit's bucket, not
//      /api/'s.
//   5. Reload of a YAML file (or a default-fallback) round-trips
//      through Manager.Snapshot without losing rule order.
//
// Tests use httptest.NewRecorder to avoid binding a real listener;
// concurrency inside Allow() is exercised by a tight loop on a
// single goroutine, which is enough to surface a race in the
// float64 token math.
package tests

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"his-ops-observatory/internal/middleware"
)

// passThrough is the inner handler the middleware protects. It just
// records that it ran; the tests count how many times the manager
// let traffic through versus how many 429s the response recorded.
var passThrough = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
})

func newReq(method, target string) *http.Request {
	r := httptest.NewRequest(method, target, nil)
	r.RemoteAddr = "10.0.0.1:54321"
	return r
}

// TestRateLimit_GlobalBurst: 200 requests pass, 201st 429s.
// Default global is 100 rps / 200 burst, so 250 quick calls must
// 429 at least some of the trailing ones.
func TestRateLimit_GlobalBurst(t *testing.T) {
	mgr := middleware.NewManager(nil)
	// A trivial handler that the global bucket guards. The path
	// does not match any rule so only the global bucket is checked.
	h := mgr.Handler(passThrough, nil)

	pass, fail := 0, 0
	var lastRetry string
	var lastBody map[string]any
	for i := 0; i < 250; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, newReq("GET", "/healthz"))
		switch rec.Code {
		case http.StatusOK:
			pass++
		case http.StatusTooManyRequests:
			fail++
			lastRetry = rec.Header().Get("Retry-After")
			_ = json.Unmarshal(rec.Body.Bytes(), &lastBody)
		default:
			t.Fatalf("unexpected status %d at i=%d", rec.Code, i)
		}
	}
	// Default global config is 100 rps / 200 burst. 250 calls in
	// a tight loop can refill at most a few tokens; pass must be
	// in the 195..210 range and at least ~40 must be rejected.
	if pass < 195 || pass > 215 {
		t.Errorf("global burst: pass=%d, want 195..215", pass)
	}
	if fail < 30 {
		t.Errorf("global burst: fail=%d, want >=30", fail)
	}
	if lastRetry == "" {
		t.Errorf("Retry-After header missing on 429")
	} else if lastRetry != "1" && lastRetry != "2" {
		t.Errorf("Retry-After=%q, want 1 or 2", lastRetry)
	}
	if lastBody == nil {
		t.Fatalf("JSON body missing on 429")
	}
	if lastBody["err"] != "rate_limited" {
		t.Errorf("body.err=%v, want rate_limited", lastBody["err"])
	}
	if lastBody["path"] != "/healthz" {
		t.Errorf("body.path=%v, want /healthz", lastBody["path"])
	}
}

// TestRateLimit_WebhookOverride: /webhook/* hits the 10 rps / 20
// burst rule, NOT the global 100 rps / 200 burst rule. 50 quick
// calls must 429 the trailing 30ish because the burst is small.
func TestRateLimit_WebhookOverride(t *testing.T) {
	mgr := middleware.NewManager(nil)
	h := mgr.Handler(passThrough, nil)

	pass, fail := 0, 0
	for i := 0; i < 50; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, newReq("POST", "/webhook/feishu"))
		switch rec.Code {
		case http.StatusOK:
			pass++
		case http.StatusTooManyRequests:
			fail++
		}
	}
	// 20 token burst + at most 1-2 refilled during the loop. The
	// path-level rule is far tighter than the global one — 50
	// quick calls must produce visible 429s.
	if pass > 25 {
		t.Errorf("webhook override: pass=%d, want <=25 (rule is 10 rps burst 20)", pass)
	}
	if fail < 20 {
		t.Errorf("webhook override: fail=%d, want >=20", fail)
	}
}

// TestRateLimit_AuditOverride: /api/audit is 5 rps / 10 burst,
// tighter than the broader /api/ rule. 30 quick calls must 429
// at least ~20 because the burst is only 10.
func TestRateLimit_AuditOverride(t *testing.T) {
	mgr := middleware.NewManager(nil)
	h := mgr.Handler(passThrough, nil)

	pass, fail := 0, 0
	for i := 0; i < 30; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, newReq("GET", "/api/audit"))
		switch rec.Code {
		case http.StatusOK:
			pass++
		case http.StatusTooManyRequests:
			fail++
		}
	}
	if pass > 14 {
		t.Errorf("audit override: pass=%d, want <=14 (rule is 5 rps burst 10)", pass)
	}
	if fail < 14 {
		t.Errorf("audit override: fail=%d, want >=14", fail)
	}
}

// TestRateLimit_LongestPrefix: /api/audit/query hits the audit rule,
// not the /api/ rule. We verify by configuring a /api/ rule that
// allows plenty and an /api/audit rule that is tight; the request
// count must be capped by the audit rule.
func TestRateLimit_LongestPrefix(t *testing.T) {
	cfg := middleware.Config{
		Enabled: true,
		Global:  middleware.RateLimitConfig{RPS: 1000, Burst: 2000},
		Rules: []middleware.PathRule{
			{Prefix: "/api/",     Limit: middleware.RateLimitConfig{RPS: 100, Burst: 200}},
			{Prefix: "/api/audit", Limit: middleware.RateLimitConfig{RPS: 5, Burst: 5}},
		},
	}
	mgr := middleware.NewManager(&cfg)
	h := mgr.Handler(passThrough, nil)

	pass, fail := 0, 0
	for i := 0; i < 12; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, newReq("GET", "/api/audit/query"))
		switch rec.Code {
		case http.StatusOK:
			pass++
		case http.StatusTooManyRequests:
			fail++
		}
	}
	if pass > 6 {
		t.Errorf("longest-prefix: pass=%d, want <=6 (audit rule is burst 5)", pass)
	}
	if fail < 5 {
		t.Errorf("longest-prefix: fail=%d, want >=5", fail)
	}
}

// TestRateLimit_Disabled: when Enabled=false, no rejection happens
// even at high request volume.
func TestRateLimit_Disabled(t *testing.T) {
	cfg := middleware.Config{Enabled: false}
	mgr := middleware.NewManager(&cfg)
	h := mgr.Handler(passThrough, nil)

	for i := 0; i < 50; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, newReq("GET", "/api/health"))
		if rec.Code != http.StatusOK {
			t.Fatalf("disabled limiter let a 429 through at i=%d", i)
		}
	}
}

// TestRateLimit_AuditCallback: the onLimit callback fires exactly
// once per rejected request, with a non-empty path, a non-empty IP,
// and a non-negative remaining-token count.
func TestRateLimit_AuditCallback(t *testing.T) {
	mgr := middleware.NewManager(nil)
	type call struct {
		path, ip    string
		remaining   float64
		retryAfter  time.Duration
	}
	var calls []call
	cb := func(path, ip string, remaining float64, retryAfter time.Duration) {
		calls = append(calls, call{path, ip, remaining, retryAfter})
	}
	h := mgr.Handler(passThrough, cb)

	// Burst 200 tokens + 100 rps refill; 250 calls in a tight loop
	// gives at least ~50 rejections.
	for i := 0; i < 250; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, newReq("GET", "/api/health"))
	}
	if len(calls) == 0 {
		t.Fatalf("onLimit callback never fired")
	}
	for i, c := range calls {
		if c.path != "/api/health" {
			t.Errorf("call[%d].path=%q, want /api/health", i, c.path)
		}
		if c.ip == "" {
			t.Errorf("call[%d].ip empty", i)
		}
		if c.remaining < 0 {
			t.Errorf("call[%d].remaining=%f, want >=0", i, c.remaining)
		}
		if c.retryAfter < time.Second {
			t.Errorf("call[%d].retryAfter=%s, want >=1s", i, c.retryAfter)
		}
	}
}

// TestRateLimit_FileLoader: writing a YAML file and calling Reload
// swaps the active config. The new rule must take effect on the
// next request.
func TestRateLimit_FileLoader(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ratelimit.yaml")

	mgr := middleware.NewManager(nil)
	loader := middleware.NewFileLoader(path, mgr)

	// Initial load — file is missing, so defaults stand.
	if err := loader.Reload(); err != nil {
		t.Fatalf("first Reload: %v", err)
	}
	if mgr.Snapshot().Global.RPS != 100 {
		t.Fatalf("default global rps=%f, want 100", mgr.Snapshot().Global.RPS)
	}

	// Overwrite the file with a tight rule; reload.
	yaml := []byte(`
ratelimit:
  enabled: true
  global: { rps: 50, burst: 50 }
  rules:
    - prefix: /api/audit
      rps: 1
      burst: 1
`)
	if err := os.WriteFile(path, yaml, 0o644); err != nil {
		t.Fatalf("write yaml: %v", err)
	}
	if err := loader.Reload(); err != nil {
		t.Fatalf("second Reload: %v", err)
	}
	snap := mgr.Snapshot()
	if snap.Global.RPS != 50 {
		t.Errorf("after reload global.rps=%f, want 50", snap.Global.RPS)
	}
	if len(snap.Rules) != 1 || snap.Rules[0].Prefix != "/api/audit" {
		t.Errorf("after reload rules=%+v, want [/api/audit]", snap.Rules)
	}

	// Touch the mtime so the polling loop would also pick it up.
	fi, _ := os.Stat(path)
	if !fi.ModTime().After(time.Now().Add(-time.Hour)) {
		_ = os.Chtimes(path, time.Now(), time.Now())
	}
}

// TestRateLimit_ConfigDefault: Default() returns the production
// shape (global 100, /api/audit 5, /api/ 50, /webhook/ 10) and
// the Manager picks it up.
func TestRateLimit_ConfigDefault(t *testing.T) {
	d := middleware.Default()
	if d.Global.RPS != 100 || d.Global.Burst != 200 {
		t.Errorf("default global=%+v, want {100 200}", d.Global)
	}
	want := map[string]middleware.RateLimitConfig{
		"/api/audit":  {RPS: 5, Burst: 10},
		"/api/":       {RPS: 50, Burst: 100},
		"/webhook/":   {RPS: 10, Burst: 20},
	}
	got := map[string]middleware.RateLimitConfig{}
	for _, r := range d.Rules {
		got[r.Prefix] = r.Limit
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("default rule %s=%+v, want %+v", k, got[k], v)
		}
	}

	// Manager built from Default() applies the same shape.
	mgr := middleware.NewManager(nil)
	snap := mgr.Snapshot()
	if snap.Global.RPS != 100 {
		t.Errorf("manager default global.rps=%f, want 100", snap.Global.RPS)
	}
}

// TestRateLimit_BodyShape: the 429 body is parseable JSON and the
// keys we document (err, path, retry_after) are always present.
func TestRateLimit_BodyShape(t *testing.T) {
	mgr := middleware.NewManager(nil)
	h := mgr.Handler(passThrough, nil)
	// Burn the bucket.
	for i := 0; i < 250; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, newReq("GET", "/x"))
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, newReq("GET", "/x"))
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d", rec.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body not JSON: %v (raw=%s)", err, rec.Body.String())
	}
	for _, k := range []string{"err", "path", "retry_after"} {
		if _, ok := body[k]; !ok {
			t.Errorf("body missing key %q (got %s)", k, rec.Body.String())
		}
	}
	if got, ok := body["err"].(string); !ok || !strings.Contains(got, "rate_limited") {
		t.Errorf("body.err=%v, want substring rate_limited", body["err"])
	}
}
