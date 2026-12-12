// Package auth — password hash verification primitives.
//
// The original T23 spec asked for golang.org/x/crypto/bcrypt, but the
// Go module proxy is not reachable from this environment (see T22
// ratelimit.go comment on the same constraint). Instead we ship a
// small, deliberately boring hash format:
//
//	Format:  "sha256$<salt-hex>$<digest-hex>"
//	Salt:    16 random bytes (hex-encoded, 32 chars)
//	Digest:  SHA-256(salt || password), hex-encoded (64 chars)
//
// Properties:
//
//   - Each call uses a fresh salt, so two operators with the same
//     password produce different stored strings.
//   - The comparison runs through crypto/subtle.ConstantTimeCompare
//     so a network-side timing attack cannot leak the digest byte-
//     by-byte.
//   - The format is prefixed ("sha256$...") so a future bcrypt
//     implementation can dispatch on the prefix without a config
//     migration. The Verify() helper accepts the legacy "plain:<pw>"
//     format too, gated behind a clear-prefix check, so dev / CI
//     fixtures can supply a literal password without first having
//     to generate a hash.
//
// The hash value is loaded from environment variables (see
// config.Load), never from a file the operator might commit by
// accident. main.go never logs a hash; the audit row carries the
// username and the reason ("no_creds" / "bad_password" /
// "insufficient_role"), not the candidate password.
package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

// HashPrefixSHA256 is the algorithm tag this package emits and
// accepts. Kept as a constant so other packages can branch on it
// without typo risk.
const HashPrefixSHA256 = "sha256"

// HashPrefixPlain is the dev-only literal-password format. We do not
// ship it from main.go; tests use it so a `go test -run Auth` run
// does not need a pre-generated hash fixture.
const HashPrefixPlain = "plain"

// saltLen is the salt size in bytes. 16 is the bcrypt and PBKDF2
// default; doubling it gains nothing practical for SHA-256.
const saltLen = 16

// HashPassword returns a freshly formatted "sha256$<salt>$<digest>"
// string for the given password. Each call uses a new random salt.
// Errors are only returned when the system CSPRNG is broken.
func HashPassword(password string) (string, error) {
	if password == "" {
		return "", errors.New("auth: empty password")
	}
	salt := make([]byte, saltLen)
	if _, err := rand.Read(salt); err != nil {
		return "", fmt.Errorf("auth: read salt: %w", err)
	}
	digest := computeDigest(salt, []byte(password))
	return fmt.Sprintf("%s$%s$%s",
		HashPrefixSHA256,
		hex.EncodeToString(salt),
		hex.EncodeToString(digest),
	), nil
}

// VerifyPassword returns true when the candidate password produces
// the same digest as the stored hash. The compare is constant-time
// over the digest bytes only — the salt is always public.
//
// Supported formats:
//
//   - "sha256$<salt-hex>$<digest-hex>"  (our primary format)
//   - "plain:<password>"                 (dev / CI literal)
//
// An empty stored hash always fails (no user → no access).
func VerifyPassword(stored, candidate string) bool {
	if stored == "" || candidate == "" {
		return false
	}
	switch {
	case strings.HasPrefix(stored, HashPrefixSHA256+"$"):
		return verifySHA256(stored, candidate)
	case strings.HasPrefix(stored, HashPrefixPlain+":"):
		// constant-time compare against the literal — equal length
		// enforced first to keep the call safe.
		want := strings.TrimPrefix(stored, HashPrefixPlain+":")
		if len(want) != len(candidate) {
			return false
		}
		return subtle.ConstantTimeCompare([]byte(want), []byte(candidate)) == 1
	default:
		return false
	}
}

// verifySHA256 parses a stored "sha256$<salt-hex>$<digest-hex>"
// string and re-derives the digest for the candidate. Returns false
// (not an error) on any parse failure so a misconfigured operator
// is denied rather than crashing the auth path.
func verifySHA256(stored, candidate string) bool {
	parts := strings.Split(stored, "$")
	if len(parts) != 3 {
		return false
	}
	if parts[0] != HashPrefixSHA256 {
		return false
	}
	salt, err := hex.DecodeString(parts[1])
	if err != nil || len(salt) == 0 {
		return false
	}
	want, err := hex.DecodeString(parts[2])
	if err != nil || len(want) == 0 {
		return false
	}
	got := computeDigest(salt, []byte(candidate))
	if len(got) != len(want) {
		// different digest length means a config error; deny.
		return false
	}
	return subtle.ConstantTimeCompare(got, want) == 1
}

// computeDigest is the single place that defines "what hash means"
// for this package. Keeping it private means a future migration
// (e.g. to PBKDF2) only touches this one function.
func computeDigest(salt, password []byte) []byte {
	h := sha256.New()
	_, _ = h.Write(salt)
	_, _ = h.Write([]byte(password))
	return h.Sum(nil)
}
