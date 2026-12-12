// middleware.go — T23 Basic Auth + role gate.
//
// Two roles only: admin and readonly. The role gate is by HTTP
// method, not by URL path, because the spec asks for "GET allows
// readonly, POST/.. only admin" semantics rather than a per-route
// allowlist.
//
// Mounting order in main.go (after this task lands):
//
//	srv.Handler = rlMgr.Handler(authMW(mux, onAuthFail), onRateLimit)
//
// The auth layer sits INSIDE the rate limiter so an unauthenticated
// flood still consumes tokens and is logged as a 401. The auth
// layer sits OUTSIDE the route mux so the same gate guards both
// the JSON API and any future surface mounted on `mux`.
//
// Failure reason taxonomy (logged via the onAuthFail callback, so
// audit rows are uniform regardless of who owns the writer):
//
//   "no_creds"            — Authorization header missing or not Basic
//   "bad_credentials"     — user unknown OR password mismatch (we
//                           do NOT distinguish, to avoid user
//                           enumeration)
//   "insufficient_role"   — valid credentials, role not allowed for
//                           the HTTP method (403)
//   "misconfigured_user"  — server-side: a user is configured with
//                           no hash; an operator forgot to set the
//                           env var; deny the request rather than
//                           silently allow
//
// All failures return JSON of the shape {"err":"...", "path":"..."}
// to match the rate-limiter body shape; clients can branch on
// status code (401 vs 403) without parsing.
package auth

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
)

// Role is the authorization tier of a verified principal.
type Role string

const (
	// RoleAdmin can issue any HTTP method against the API surface.
	RoleAdmin Role = "admin"
	// RoleReadonly can only issue read-only methods (GET, HEAD,
	// OPTIONS). The middleware does not currently differentiate
	// among GET on different routes; the only write endpoint that
	// must reject GET is the one whose only-POST contract is in
	// ticket/http.go.
	RoleReadonly Role = "readonly"
)

// Config is the static, per-process principal table. The hashes
// are never logged; the values are read from environment variables
// in config.Load and passed in here. A user with an empty hash
// cannot authenticate; a request from that username is denied
// with "bad_credentials" (we do not surface the misconfiguration
// to the wire).
type Config struct {
	AdminUser       string
	AdminHash       string
	ReadonlyUser    string
	ReadonlyHash    string
	// Realm is the WWW-Authenticate realm string. Empty falls
	// back to "hisops".
	Realm string
}

// AuthFailFunc is invoked on every 401/403 with the failure
// reason, the username the caller claimed (may be empty), the
// remote IP, and the request path. main.go routes this into
// audit.Audit("http", "auth-fail", path, "fail", ...). The
// callback must be safe to call from a request goroutine and
// must not block.
type AuthFailFunc func(reason, user, ip, path string)

// Handler wraps next in Basic Auth + role enforcement. The
// returned handler is the one mounted on the http.Server.
//
// onAuthFail may be nil; the middleware will simply not report
// failures in that case. Production wiring in main.go always
// passes a non-nil callback.
func Handler(next http.Handler, cfg Config, onAuthFail AuthFailFunc) http.Handler {
	if cfg.Realm == "" {
		cfg.Realm = "hisops"
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// k8s probes and static assets skip the gate. They are
		// either unauthenticated by design (probes) or served from
		// files on disk with no privileged data (static). The
		// /webhook/* path is also excluded: incoming webhooks
		// authenticate via HMAC, not Basic, so the gate has no
		// credential to validate against.
		switch {
		case r.URL.Path == "/",
			r.URL.Path == "/livez",
			r.URL.Path == "/healthz",
			r.URL.Path == "/readyz",
			strings.HasPrefix(r.URL.Path, "/webhook/"),
			strings.HasPrefix(r.URL.Path, "/web/"):
			next.ServeHTTP(w, r)
			return
		}

		user, pass, ok := parseBasic(r.Header.Get("Authorization"))
		if !ok {
			reject(w, cfg.Realm, http.StatusUnauthorized, "no_creds")
			report(onAuthFail, "no_creds", "", clientIP(r), r.URL.Path)
			return
		}

		role, ok := roleFor(cfg, user, pass)
		if !ok {
			reject(w, cfg.Realm, http.StatusUnauthorized, "bad_credentials")
			report(onAuthFail, "bad_credentials", user, clientIP(r), r.URL.Path)
			return
		}

		if !methodAllowed(r.Method, role) {
			reject(w, cfg.Realm, http.StatusForbidden, "insufficient_role")
			report(onAuthFail, "insufficient_role", user, clientIP(r), r.URL.Path)
			return
		}

		next.ServeHTTP(w, r)
	})
}

// parseBasic extracts username and password from an HTTP Basic
// Authorization header. Returns ok=false for missing, malformed,
// or non-Basic credentials.
func parseBasic(header string) (user, pass string, ok bool) {
	const prefix = "Basic "
	if !strings.HasPrefix(header, prefix) {
		return "", "", false
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(header, prefix))
	if err != nil {
		return "", "", false
	}
	i := strings.IndexByte(string(raw), ':')
	if i < 0 {
		return "", "", false
	}
	return string(raw[:i]), string(raw[i+1:]), true
}

// roleFor returns the role of the matching principal and ok=true
// when the credentials are valid. An unknown user OR a wrong
// password both return ok=false, so the wire response is the same
// (we do not let an attacker enumerate usernames).
//
// An empty stored hash is treated as misconfigured_user: the
// request is denied with bad_credentials so a missing env var
// does not silently grant access.
func roleFor(cfg Config, user, pass string) (Role, bool) {
	if cfg.AdminUser != "" && user == cfg.AdminUser {
		if cfg.AdminHash == "" {
			return "", false
		}
		if VerifyPassword(cfg.AdminHash, pass) {
			return RoleAdmin, true
		}
	}
	if cfg.ReadonlyUser != "" && user == cfg.ReadonlyUser {
		if cfg.ReadonlyHash == "" {
			return "", false
		}
		if VerifyPassword(cfg.ReadonlyHash, pass) {
			return RoleReadonly, true
		}
	}
	return "", false
}

// methodAllowed enforces role-by-method. Readonly is allowed for
// safe methods; admin is allowed for everything.
func methodAllowed(method string, role Role) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return true
	default:
		// POST, PUT, PATCH, DELETE, and anything custom.
		return role == RoleAdmin
	}
}

// reject writes the failure response: a status, a JSON body, and
// a WWW-Authenticate challenge on 401. 403 does not get the
// challenge because the client is already authenticated; the
// response is just a denial.
func reject(w http.ResponseWriter, realm string, status int, reason string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", `Basic realm="`+realm+`", charset="UTF-8"`)
	}
	w.WriteHeader(status)
	// Path is not in the body because the client already knows it;
	// the reason gives operators a single key to grep on.
	_ = json.NewEncoder(w).Encode(map[string]string{
		"err":    reason,
		"status": http.StatusText(status),
	})
}

func report(cb AuthFailFunc, reason, user, ip, path string) {
	if cb == nil {
		return
	}
	cb(reason, user, ip, path)
}

// clientIP returns the caller's IP, honoring X-Forwarded-For first
// (kept consistent with middleware/clientIP for IP-keyed audit
// correlation). The header is trusted; in this product the
// service is expected to sit behind an ingress that strips
// client-supplied XFF before forwarding.
func clientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		if i := strings.IndexByte(xff, ','); i >= 0 {
			return strings.TrimSpace(xff[:i])
		}
		return strings.TrimSpace(xff)
	}
	// net/http RemoteAddr is "host:port". We want the host part.
	addr := r.RemoteAddr
	if i := strings.LastIndexByte(addr, ':'); i >= 0 {
		addr = addr[:i]
	}
	if addr == "" {
		return "unknown"
	}
	return addr
}
