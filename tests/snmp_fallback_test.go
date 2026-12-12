// snmp_fallback_test.go: T5 — verify the SNMP collector flips to
// Degraded (syslog-only) after the configured consecutive-error
// threshold and writes a structured "snmp-degraded" entry to
// logs/audit.log; verify auto-recovery once the SendFn seam starts
// returning values again.
//
// The test is hermetic: no real UDP traffic, no real printer. SendFn
// is injected to deterministically produce errors and successes, and
// the audit writer is injected to a temp file so the assertion is
// byte-stable and does not need a chdir or filesystem fixture.
package tests

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"his-ops-observatory/internal/collect/snmp"
	"his-ops-observatory/internal/store"
)

// memAudit is a thread-safe in-memory AuditWriter that also keeps the
// raw line so the test can assert against the JSON shape the file
// writer would produce (T20+ will move fileAuditWriter into its own
// package and reuse this contract).
type memAudit struct {
	mu   sync.Mutex
	kind []string
	line [][]byte
}

func (m *memAudit) Write(kind string, fields map[string]string) error {
	entry := map[string]any{"ts": time.Now().UTC().Format(time.RFC3339Nano), "kind": kind}
	keys := make([]string, 0, len(fields))
	for k := range fields {
		keys = append(keys, k)
	}
	sortStrings(keys)
	for _, k := range keys {
		entry[k] = fields[k]
	}
	buf, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.kind = append(m.kind, kind)
	m.line = append(m.line, append(buf, '\n'))
	return nil
}

func (m *memAudit) hasKind(want string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, k := range m.kind {
		if k == want {
			return true
		}
	}
	return false
}

func (m *memAudit) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.kind)
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j-1] > s[j]; j-- {
			s[j-1], s[j] = s[j-1], s[j]
		}
	}
}

// openTempStore creates a SQLite store in a temp dir and returns it
// plus a cleanup func. Each test gets its own DB so they can run in
// parallel without write conflicts.
func openTempStore(t *testing.T) (*store.Store, func()) {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "snmp-test.db")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	return st, func() { _ = st.Close() }
}

// TestSNMPFallback_BadCommunityThenRecovery is the headline T5
// scenario: SendFn returns errors for the first 3 polls (threshold)
// → Degraded + "snmp-degraded" audit entry. After the threshold the
// SendFn is flipped to success and we expect Degraded to clear on
// the second consecutive OK tick, with a matching "snmp-recovered"
// audit entry. The syslog listener runs the whole time so events
// keep flowing.
func TestSNMPFallback_BadCommunityThenRecovery(t *testing.T) {
	st, cleanup := openTempStore(t)
	defer cleanup()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	audit := &memAudit{}

	var mode atomic.Int32 // 0 = error, 1 = ok
	mode.Store(0)
	sendFn := func(ctx context.Context, target, community, oid string) (string, error) {
		if mode.Load() == 0 {
			return "", errors.New("snmp: read: connection refused")
		}
		return "ok", nil
	}

	c := snmp.New(snmp.Config{
		Community: "invalid",
		Targets:   []string{"192.0.2.10:161", "192.0.2.11:161"},
		Interval:  50 * time.Millisecond,
		MachineID: "m-test",
		SendFn:    sendFn,
	}, st, log, audit)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { _ = c.Run(ctx); close(done) }()

	// Drive ≥3 error polls (ErrorThreshold=3, but tickAll ticks
	// immediately on Run + every 50ms; give it 300ms to be safe).
	time.Sleep(300 * time.Millisecond)
	if !c.Degraded.Load() {
		t.Fatalf("expected Degraded after %d errors, got false (audit=%d)", 3, audit.count())
	}
	if !audit.hasKind("snmp-degraded") {
		t.Fatalf("expected snmp-degraded audit entry, got kinds=%v", audit.kind)
	}
	// Validate the audit line shape: kind + reason + mode=syslog-only
	found := false
	audit.mu.Lock()
	for _, ln := range audit.line {
		var parsed map[string]any
		if err := json.Unmarshal(ln, &parsed); err == nil {
			if parsed["kind"] == "snmp-degraded" && parsed["mode"] == "syslog-only" {
				if reason, ok := parsed["reason"].(string); ok && strings.HasPrefix(reason, "consecutive_errors=") {
					found = true
				}
			}
		}
	}
	audit.mu.Unlock()
	if !found {
		t.Fatalf("expected snmp-degraded audit line with reason=consecutive_errors=N and mode=syslog-only, got lines=%v", audit.line)
	}

	// Flip SendFn to success and wait for recovery (recoveryThreshold=2
	// successful ticks while Degraded).
	mode.Store(1)
	time.Sleep(400 * time.Millisecond)
	if c.Degraded.Load() {
		t.Fatal("expected Degraded to clear after recoveryThreshold successes")
	}
	if !audit.hasKind("snmp-recovered") {
		t.Fatalf("expected snmp-recovered audit entry, got kinds=%v", audit.kind)
	}
	cancel()
	<-done
}

// TestSNMPFallback_DisabledWhenNoCommunity verifies the collector
// shuts down cleanly when HISOPS_SNMP_COMMUNITY is empty: no audit
// entry, no poll, no error.
func TestSNMPFallback_DisabledWhenNoCommunity(t *testing.T) {
	st, cleanup := openTempStore(t)
	defer cleanup()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	audit := &memAudit{}

	c := snmp.New(snmp.Config{
		Community: "", // disabled
		Targets:   []string{"192.0.2.10:161"},
		Interval:  50 * time.Millisecond,
		MachineID: "m-test",
	}, st, log, audit)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { _ = c.Run(ctx); close(done) }()
	time.Sleep(150 * time.Millisecond)
	if c.Degraded.Load() {
		t.Error("disabled collector should not enter Degraded")
	}
	if audit.count() != 0 {
		t.Errorf("disabled collector should not write audit entries, got %d", audit.count())
	}
	cancel()
	<-done
}

// TestSNMPFallback_DisabledWhenNoTargets verifies the empty-targets
// path: even with a community set, no targets means no poll, no
// audit, no degradation.
func TestSNMPFallback_DisabledWhenNoTargets(t *testing.T) {
	st, cleanup := openTempStore(t)
	defer cleanup()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	audit := &memAudit{}

	c := snmp.New(snmp.Config{
		Community: "public",
		Targets:   nil, // no targets
		Interval:  50 * time.Millisecond,
		MachineID: "m-test",
	}, st, log, audit)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { _ = c.Run(ctx); close(done) }()
	time.Sleep(150 * time.Millisecond)
	if c.Degraded.Load() {
		t.Error("no-targets collector should not enter Degraded")
	}
	if audit.count() != 0 {
		t.Errorf("no-targets collector should not write audit entries, got %d", audit.count())
	}
	cancel()
	<-done
}

// TestSNMPFallback_AuditFileShape is the persistence-level guard:
// the produced log line matches the format the operator will see
// in production. The audit log lives under logs/audit.log by
// default but T5 redirects to a temp file so the assertion is
// hermetic.
func TestSNMPFallback_AuditFileShape(t *testing.T) {
	tmp := t.TempDir()
	logPath := filepath.Join(tmp, "audit.log")
	w := newFileAuditWriter(logPath)
	if err := w.Write("snmp-degraded", map[string]string{
		"reason": "consecutive_errors=3",
		"mode":   "syslog-only",
	}); err != nil {
		t.Fatalf("write: %v", err)
	}
	body, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	line := strings.TrimRight(string(body), "\n")
	// Go's json.Marshal sorts map keys alphabetically, so the line
	// starts with `{"kind":...}` not `{"ts":...}`. We only assert
	// field presence; the audit_helpers.go file builds a fixed
	// (kind, ts, ...sorted) entry, so all four fields must appear.
	for _, want := range []string{
		`"kind":"snmp-degraded"`,
		`"ts":`,
		`"mode":"syslog-only"`,
		`"reason":"consecutive_errors=3"`,
	} {
		if !strings.Contains(line, want) {
			t.Errorf("audit line missing %s: %q", want, line)
		}
	}
}
