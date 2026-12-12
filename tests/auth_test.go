// auth_test.go: T23 — Basic Auth + role-based gate coverage.
//
// What this file pins down:
//   1. VerifyPassword round-trips for the sha256$salt$digest format
//      (the only format this binary actually accepts in production).
//      A wrong password always returns false; the right password
//      returns true; an empty stored hash always returns false.
//   2. Handler — no creds: 401 + WWW-Authenticate + audit callback
//      fires with reason=no_creds.
//   3. Handler — bad password: 401, audit reason=bad_credentials.
//      We do NOT distinguish "unknown user" from "wrong password"
//      on the wire, but the audit row carries the claimed username
//      for operator triage.
//   4. Handler — readonly GET: 200 (read methods are allowed for
//      both roles).
//   5. Handler — readonly POST: 403, audit reason=insufficient_role.
//   6. Handler — admin POST: 200 (admin can do anything).
//   7. Handler — public paths (probes, webhooks, static) skip the
//      gate entirely; a request with no Authorization header still
//      gets the livez 200.
//   8. The rate-limiter wrap is preserved: auth runs inside the
//      limiter so 401s still consume tokens. (Indirectly via main.go;
//      this test exercises the auth handler directly.)
//
// All tests build an auth.Config from `plain:` hashes so they run
// without a separate key-derivation step. Production code uses
// HISOPS_ADMIN_PASSWORD_HASH=sha256$...; the test never reads that
// env var to keep dev fixtures from leaking into the test process.
package tests

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"his-ops-observatory/internal/auth"
)

// testCredentials sets up an admin + readonly pair whose hashes
// are stored in the dev-only "plain:<password>" format. The real
// service uses sha256$salt$digest; VerifyPassword is format-
// agnostic so the same handler logic covers both.
func testCredentials(t *testing.T) (auth.Config, string, string) {
	t.Helper()
	cfg := auth.Config{
		AdminUser:    "admin",
		AdminHash:    "plain:secret",
		ReadonlyUser: "viewer",
		ReadonlyHash: "plain:readonlypw",
		Realm:        "hisops-test",
	}
	return cfg, "admin", "viewer"
}

// recordingFailCb is a thread-safe onAuthFail sink the tests
// inspect to assert the audit row was written with the right
// reason/user/path triple.
type recordingFailCb struct {
	mu    sync.Mutex
	calls []authFailCall
}

type authFailCall struct {
	reason, user, ip, path string
}

func (r *recordingFailCb) callback() auth.AuthFailFunc {
	return func(reason, user, ip, path string) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.calls = append(r.calls, authFailCall{reason, user, ip, path})
	}
}

func (r *recordingFailCb) callsSnapshot() []authFailCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]authFailCall, len(r.calls))
	copy(out, r.calls)
	return out
}

// TestAuth_HashFormat: round-trip the sha256$salt$digest format.
// This is the only format production accepts. VerifyPassword must
// accept a fresh hash and reject any mutated part.
func TestAuth_HashFormat(t *testing.T) {
	stored, err := auth.HashPassword("correct horse battery staple")
	if err != nil {
		t.Fatalf("HashPassword: %v", err)
	}
	if !strings.HasPrefix(stored, "sha256$") {
		t.Fatalf("stored=%q, want sha256$ prefix", stored)
	}
	if !auth.VerifyPassword(stored, "correct horse battery staple") {
		t.Errorf("VerifyPassword(stored, correct) = false, want true")
	}
	if auth.VerifyPassword(stored, "wrong") {
		t.Errorf("VerifyPassword(stored, wrong) = true, want false")
	}
	// Mutate the digest byte. Constant-time compare must catch this.
	parts := strings.Split(stored, "$")
	bad := parts[0] + "$" + parts[1] + "$" + "00" + parts[2][2:]
	if auth.VerifyPassword(bad, "correct horse battery staple") {
		t.Errorf("VerifyPassword with mutated digest = true, want false")
	}
	// Mutate the salt: should also fail (different digest).
	badSalt := parts[0] + "$" + "00" + parts[1][2:] + "$" + parts[2]
	if auth.VerifyPassword(badSalt, "correct horse battery staple") {
		t.Errorf("VerifyPassword with mutated salt = true, want false")
	}
	// Empty stored hash always fails.
	if auth.VerifyPassword("", "anything") {
		t.Errorf("VerifyPassword with empty stored = true, want false")
	}
	// Unknown prefix must not crash; must deny.
	if auth.VerifyPassword("garbage:stuff", "anything") {
		t.Errorf("VerifyPassword with unknown prefix = true, want false")
	}
}

// TestAuth_NoCreds: missing Authorization header → 401 + WWW-Authenticate
// challenge. Audit row recorded with reason=no_creds.
func TestAuth_NoCreds(t *testing.T) {
	cfg, _, _ := testCredentials(t)
	rec := &recordingFailCb{}
	h := auth.Handler(echo200(), cfg, rec.callback())

	r := httptest.NewRequest("GET", "/api/events", nil)
	r.RemoteAddr = "10.0.0.1:54321"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)

	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status=%d, want 401", w.Code)
	}
	if got := w.Header().Get("WWW-Authenticate"); !strings.Contains(got, `Basic realm="hisops-test"`) {
		t.Errorf("WWW-Authenticate=%q, want Basic realm=\"hisops-test\"", got)
	}
	if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("Content-Type=%q, want application/json", ct)
	}
	var body map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("body not JSON: %v", err)
	}
	if body["err"] != "no_creds" {
		t.Errorf("body.err=%q, want no_creds", body["err"])
	}
	// Echo handler must NOT have been called.
	calls := rec.callsSnapshot()
	if len(calls) != 1 {
		t.Fatalf("onAuthFail calls=%d, want 1", len(calls))
	}
	if calls[0].reason != "no_creds" || calls[0].user != "" || calls[0].path != "/api/events" {
		t.Errorf("onAuthFail call=%+v, want reason=no_creds user='' path=/api/events", calls[0])
	}
	if calls[0].ip != "10.0.0.1" {
		t.Errorf("onAuthFail ip=%q, want 10.0.0.1", calls[0].ip)
	}
}

// TestAuth_BadPassword: wrong password → 401, audit reason=bad_credentials.
// The wire response is identical to "unknown user" so attackers
// cannot enumerate usernames.
func TestAuth_BadPassword(t *testing.T) {
	cfg, _, _ := testCredentials(t)
	rec := &recordingFailCb{}
	h := auth.Handler(echo200(), cfg, rec.callback())

	header := "Basic " + base64.StdEncoding.EncodeToString([]byte("admin:wrongpw"))
	r := httptest.NewRequest("GET", "/api/events", nil)
	r.Header.Set("Authorization", header)
	r.RemoteAddr = "10.0.0.1:54321"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)

	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status=%d, want 401", w.Code)
	}
	var body map[string]string
	_ = json.Unmarshal(w.Body.Bytes(), &body)
	if body["err"] != "bad_credentials" {
		t.Errorf("body.err=%q, want bad_credentials", body["err"])
	}
	calls := rec.callsSnapshot()
	if len(calls) != 1 || calls[0].reason != "bad_credentials" {
		t.Fatalf("onAuthFail calls=%+v, want single bad_credentials", calls)
	}
	if calls[0].user != "admin" {
		t.Errorf("user=%q, want admin (claim, not authorization)", calls[0].user)
	}
}

// TestAuth_UnknownUser: unknown user with the right password shape
// also returns bad_credentials. This is the same wire response as
// TestAuth_BadPassword so attackers cannot tell which usernames
// are configured.
func TestAuth_UnknownUser(t *testing.T) {
	cfg, _, _ := testCredentials(t)
	rec := &recordingFailCb{}
	h := auth.Handler(echo200(), cfg, rec.callback())

	header := "Basic " + base64.StdEncoding.EncodeToString([]byte("ghostuser:secret"))
	r := httptest.NewRequest("GET", "/api/events", nil)
	r.Header.Set("Authorization", header)
	r.RemoteAddr = "10.0.0.1:54321"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)

	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status=%d, want 401", w.Code)
	}
	calls := rec.callsSnapshot()
	if len(calls) != 1 || calls[0].reason != "bad_credentials" {
		t.Fatalf("onAuthFail calls=%+v, want single bad_credentials", calls)
	}
	if calls[0].user != "ghostuser" {
		t.Errorf("user=%q, want ghostuser", calls[0].user)
	}
}

// TestAuth_ReadonlyGET_OK: read methods are allowed for readonly.
func TestAuth_ReadonlyGET_OK(t *testing.T) {
	cfg, _, viewer := testCredentials(t)
	rec := &recordingFailCb{}
	h := auth.Handler(echo200(), cfg, rec.callback())

	header := "Basic " + base64.StdEncoding.EncodeToString([]byte(viewer + ":readonlypw"))
	r := httptest.NewRequest("GET", "/api/events", nil)
	r.Header.Set("Authorization", header)
	r.RemoteAddr = "10.0.0.1:54321"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)

	if w.Code != http.StatusOK {
		t.Fatalf("status=%d, want 200", w.Code)
	}
	if got := w.Body.String(); got != "ok\n" {
		t.Errorf("body=%q, want ok\\n", got)
	}
	if len(rec.callsSnapshot()) != 0 {
		t.Errorf("readonly GET should not trigger onAuthFail; got %+v", rec.callsSnapshot())
	}
}

// TestAuth_ReadonlyPOST_Forbidden: write methods on readonly → 403.
// Audit row reason=insufficient_role.
func TestAuth_ReadonlyPOST_Forbidden(t *testing.T) {
	cfg, _, viewer := testCredentials(t)
	rec := &recordingFailCb{}
	h := auth.Handler(echo200(), cfg, rec.callback())

	header := "Basic " + base64.StdEncoding.EncodeToString([]byte(viewer + ":readonlypw"))
	r := httptest.NewRequest("POST", "/api/tickets/123/transition", nil)
	r.Header.Set("Authorization", header)
	r.RemoteAddr = "10.0.0.1:54321"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)

	if w.Code != http.StatusForbidden {
		t.Fatalf("status=%d, want 403", w.Code)
	}
	var body map[string]string
	_ = json.Unmarshal(w.Body.Bytes(), &body)
	if body["err"] != "insufficient_role" {
		t.Errorf("body.err=%q, want insufficient_role", body["err"])
	}
	// 403 does NOT carry WWW-Authenticate — the client already
	// authenticated; we are denying the action.
	if w.Header().Get("WWW-Authenticate") != "" {
		t.Errorf("403 should not carry WWW-Authenticate; got %q", w.Header().Get("WWW-Authenticate"))
	}
	calls := rec.callsSnapshot()
	if len(calls) != 1 || calls[0].reason != "insufficient_role" {
		t.Fatalf("onAuthFail calls=%+v, want single insufficient_role", calls)
	}
	if calls[0].user != "viewer" {
		t.Errorf("user=%q, want viewer", calls[0].user)
	}
}

// TestAuth_AdminPOST_OK: admin can issue POSTs.
func TestAuth_AdminPOST_OK(t *testing.T) {
	cfg, admin, _ := testCredentials(t)
	rec := &recordingFailCb{}
	h := auth.Handler(echo200(), cfg, rec.callback())

	header := "Basic " + base64.StdEncoding.EncodeToString([]byte(admin + ":secret"))
	r := httptest.NewRequest("POST", "/api/tickets/123/transition", nil)
	r.Header.Set("Authorization", header)
	r.RemoteAddr = "10.0.0.1:54321"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)

	if w.Code != http.StatusOK {
		t.Fatalf("status=%d, want 200", w.Code)
	}
	if len(rec.callsSnapshot()) != 0 {
		t.Errorf("admin POST should not trigger onAuthFail; got %+v", rec.callsSnapshot())
	}
}

// TestAuth_PublicPathsBypass: probes, static, and webhooks skip the
// gate. A request with no Authorization header to /healthz still
// gets 200; an HMAC-signed webhook does not need Basic.
func TestAuth_PublicPathsBypass(t *testing.T) {
	cfg, _, _ := testCredentials(t)
	rec := &recordingFailCb{}
	h := auth.Handler(echo200(), cfg, rec.callback())

	cases := []struct {
		path string
	}{
		{"/"},
		{"/livez"},
		{"/healthz"},
		{"/readyz"},
		{"/web/"},
		{"/web/index.html"},
		{"/webhook/feishu"},
		{"/webhook/imap"},
	}
	for _, c := range cases {
		r := httptest.NewRequest("POST", c.path, nil)
		r.RemoteAddr = "10.0.0.1:54321"
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Errorf("public path %s: status=%d, want 200 (auth should not gate)", c.path, w.Code)
		}
	}
	if len(rec.callsSnapshot()) != 0 {
		t.Errorf("public-path bypass should not trigger onAuthFail; got %+v", rec.callsSnapshot())
	}
}

// TestAuth_HEADAndOptionsAllowed: HEAD and OPTIONS are also read
// methods, so readonly may use them. OPTIONS is required for CORS
// preflight; HEAD is used by health probes that strip the body.
func TestAuth_HEADAndOptionsAllowed(t *testing.T) {
	cfg, _, viewer := testCredentials(t)
	rec := &recordingFailCb{}
	h := auth.Handler(echo200(), cfg, rec.callback())

	for _, m := range []string{"HEAD", "OPTIONS"} {
		header := "Basic " + base64.StdEncoding.EncodeToString([]byte(viewer + ":readonlypw"))
		r := httptest.NewRequest(m, "/api/events", nil)
		r.Header.Set("Authorization", header)
		r.RemoteAddr = "10.0.0.1:54321"
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Errorf("%s on readonly: status=%d, want 200", m, w.Code)
		}
	}
	if len(rec.callsSnapshot()) != 0 {
		t.Errorf("HEAD/OPTIONS on readonly should not trigger onAuthFail; got %+v", rec.callsSnapshot())
	}
}

// TestAuth_NilCallbackSafe: a nil onAuthFail must not panic. This
// is a defensive guard for tests that don't care about the audit
// side effect.
func TestAuth_NilCallbackSafe(t *testing.T) {
	cfg, _, _ := testCredentials(t)
	h := auth.Handler(echo200(), cfg, nil)

	r := httptest.NewRequest("GET", "/api/events", nil)
	r.RemoteAddr = "10.0.0.1:54321"
	w := httptest.NewRecorder()
	// Should not panic.
	h.ServeHTTP(w, r)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status=%d, want 401", w.Code)
	}
}

// echo200 is the inner handler the auth middleware protects.
// It just records that it ran and writes a known body so the
// tests can assert both status and body in one shot.
func echo200() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
}
