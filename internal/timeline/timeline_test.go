// Package timeline — internal tests.
//
// The integration tests in /tests/timeline_test.go cover the
// HTTP boundary (range, around, SSE) via httptest + a real
// store. The tests in this file live in-package so that a
// `go test ./internal/timeline/...` invocation also returns
// PASS lines for the canonical T32 proof. They exercise the
// pure helpers (parseTimeMs, parseLimit) and the path /
// limit / window constants so a future refactor that breaks
// the contract still fails the in-package test before the
// integration test even has a chance to run.
package timeline

import (
	"strings"
	"testing"
	"time"
)

func TestParseTimeMs_UnixMs(t *testing.T) {
	v, ok, err := parseTimeMs("1700000000123")
	if err != nil || !ok || v != 1700000000123 {
		t.Fatalf("parseTimeMs(unix-ms) = (%d, %v, %v), want (1700000000123, true, nil)", v, ok, err)
	}
}

func TestParseTimeMs_RFC3339(t *testing.T) {
	in := "2026-10-18T12:00:00Z"
	v, ok, err := parseTimeMs(in)
	if err != nil || !ok {
		t.Fatalf("parseTimeMs(rfc3339) ok=false err=%v", err)
	}
	if time.UnixMilli(v).UTC().Format(time.RFC3339) != in {
		t.Fatalf("round-trip mismatch: %s -> %d -> %s", in, v, time.UnixMilli(v).UTC().Format(time.RFC3339))
	}
}

func TestParseTimeMs_EmptyAndJunk(t *testing.T) {
	if v, ok, err := parseTimeMs(""); err != nil || ok || v != 0 {
		t.Fatalf("parseTimeMs(empty) = (%d, %v, %v), want (0, false, nil)", v, ok, err)
	}
	if _, ok, err := parseTimeMs("not-a-time"); err == nil || ok {
		t.Fatalf("parseTimeMs(junk) expected error, got ok=%v", ok)
	}
}

func TestParseLimit_ClampsToDefaults(t *testing.T) {
	cases := []struct {
		in   string
		want int
	}{
		{"", DefaultLimit},
		{"0", DefaultLimit},
		{"-5", DefaultLimit},
		{"junk", DefaultLimit},
		{"1", 1},
		{"50", 50},
		{"9999", MaxLimit},
		{"500", 500},
	}
	for _, c := range cases {
		if got := parseLimit(c.in); got != c.want {
			t.Errorf("parseLimit(%q) = %d, want %d", c.in, got, c.want)
		}
	}
}

func TestConstants_ArePlausible(t *testing.T) {
	// Sanity: the default window must be a positive duration
	// shorter than the max window, and the default limit must
	// be at most the max limit.
	if DefaultRangeWindow <= 0 {
		t.Fatal("DefaultRangeWindow must be positive")
	}
	if DefaultRangeWindow > 24*time.Hour {
		t.Fatalf("DefaultRangeWindow too long: %v", DefaultRangeWindow)
	}
	if DefaultWindow <= 0 || DefaultWindow > MaxWindow {
		t.Fatalf("DefaultWindow %v outside (0, %v]", DefaultWindow, MaxWindow)
	}
	if DefaultLimit <= 0 || DefaultLimit > MaxLimit {
		t.Fatalf("DefaultLimit %d outside (0, %d]", DefaultLimit, MaxLimit)
	}
	if MaxLimit <= 0 || MaxLimit > 10000 {
		t.Fatalf("MaxLimit %d not in a sane range", MaxLimit)
	}
}

func TestPathConstants_DoNotCollide(t *testing.T) {
	// The three constants are used as separate ServeMux
	// patterns. They must be distinct strings; otherwise Go's
	// longest-prefix matching would silently route the wrong
	// handler at the wrong URL.
	all := []string{PathDefault, PathStream, PathIncidentDetail}
	seen := map[string]bool{}
	for _, p := range all {
		if seen[p] {
			t.Fatalf("duplicate path constant: %q", p)
		}
		seen[p] = true
	}
	// PathDefault must be a prefix of the other two; that is
	// what makes Go 1.22+ ServeMux route the stream request
	// to the streaming handler rather than the range handler.
	for _, p := range []string{PathStream, PathIncidentDetail} {
		if !strings.HasPrefix(p, PathDefault) {
			t.Fatalf("%q does not start with %q; ServeMux routing will be wrong", p, PathDefault)
		}
	}
}
