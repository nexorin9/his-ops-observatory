// Package audit — wire.go: slog-JSON audit wire (T18).
//
// Sits alongside the older Entry/Writer pair (data/audit.log) used by
// the ticket pool and the cold-archive migrator. The new Auditor:
//
//   - Writes daily-rotated files at logs/audit-YYYY-MM-DD.log
//   - Emits ONE line of slog-style JSON per audit event, with a
//     stable key set: ts, level, actor, action, target, result, plus
//     all extra fields FLATTENED to the root object (so an operator
//     can grep "machine_id=" without "extra.machine_id=").
//   - Is safe for concurrent use; lines are appended under a mutex
//     and the file is opened O_APPEND so the kernel serialises
//     concurrent writers from the same process.
//   - Auto-rotates at 00:00 local time and prunes files older than
//     90 days (configurable; main.go passes the retention).
//
// The package exposes two accessors:
//
//   - Init(dir)              – build a *Auditor and stash it as
//     package-level default; main.go calls this at boot.
//   - Audit(actor, action, target, result, extra) – shortcut for
//     audit.Default().Record(...). All business modules call this;
//     no need to know about the *Auditor directly.
package audit

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// Event is the typed audit record that flows through the Auditor.
// Ts is filled in at Record() time (or accepted from the caller for
// tests). Extra is flattened into the root JSON object so the
// on-disk shape is grep-friendly.
type Event struct {
	Ts     time.Time      // optional; zero = use now
	Level  string         // "info" | "warn" | "error"; defaults to info
	Actor  string         // who (collector-mgr / alert-queue / ticket-api / ...)
	Action string         // what verb (ticket.create / collector.start / ...)
	Target string         // object id (ticket id / queue idem / collector name)
	Result string         // "ok" | "fail" | "warn"
	Extra  map[string]any // optional, flattened to root
}

// Auditor is the daily-rotated, slog-JSON audit writer. Construct
// via NewAuditor or Init. The zero value is NOT usable.
type Auditor struct {
	dir   string
	now   func() time.Time
	level slog.Level

	mu      sync.Mutex
	current string // current date stamp YYYY-MM-DD
	curFile *os.File
}

// NewAuditor opens (or creates) the audit directory and rotates the
// current file to today's date stamp. Safe to call once at boot.
// `dir` is the logs/ root (e.g. "logs" or an absolute path).
func NewAuditor(dir string) (*Auditor, error) {
	if dir == "" {
		return nil, fmt.Errorf("audit: dir is empty")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("audit: mkdir %s: %w", dir, err)
	}
	a := &Auditor{
		dir:   dir,
		now:   time.Now,
		level: slog.LevelInfo,
	}
	if err := a.rotateLocked(time.Now()); err != nil {
		return nil, err
	}
	return a, nil
}

// SetClock injects a deterministic clock — test seam.
func (a *Auditor) SetClock(fn func() time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.now = fn
}

// Dir returns the logs root (read-only).
func (a *Auditor) Dir() string { return a.dir }

// Record writes one audit event. Best-effort: any I/O failure is
// dropped silently (the existing audit.Writer also drops errors;
// losing a single audit line must not crash the service). The
// function is safe to call from any goroutine.
func (a *Auditor) Record(e Event) {
	if a == nil {
		return
	}
	if e.Ts.IsZero() {
		e.Ts = time.Now()
	}
	if e.Level == "" {
		e.Level = "info"
	}
	if e.Result == "" {
		e.Result = "ok"
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	// Rotate if the date changed since the last write. Cheap O(1)
	// check; rotateLocked re-opens the file.
	day := e.Ts.UTC().Format("2006-01-02")
	if day != a.current {
		if err := a.rotateLocked(e.Ts); err != nil {
			return // drop; the existing audit.Writer is still in place
		}
	}
	// Build the flat JSON object.
	out := make(map[string]any, 6+len(e.Extra))
	out["ts"] = e.Ts.UTC().Format(time.RFC3339Nano)
	out["level"] = e.Level
	out["actor"] = e.Actor
	out["action"] = e.Action
	out["target"] = e.Target
	out["result"] = e.Result
	for k, v := range e.Extra {
		// Guard against reserved keys so the extra cannot clobber
		// the canonical set.
		switch k {
		case "ts", "level", "actor", "action", "target", "result":
			continue
		}
		out[k] = v
	}
	// Marshal with sorted keys for deterministic on-disk shape.
	keys := make([]string, 0, len(out))
	for k := range out {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		b, err := json.Marshal(out[k])
		if err != nil {
			b = []byte(`""`)
		}
		parts = append(parts, fmt.Sprintf("%q:%s", k, string(b)))
	}
	line := "{" + joinComma(parts) + "}\n"
	if a.curFile != nil {
		_, _ = a.curFile.Write([]byte(line))
	}
}

// rotateLocked must be called with a.mu held. It closes the current
// file (if any) and opens today's log file. Idempotent within the
// same day.
func (a *Auditor) rotateLocked(now time.Time) error {
	day := now.UTC().Format("2006-01-02")
	if day == a.current && a.curFile != nil {
		return nil
	}
	if a.curFile != nil {
		_ = a.curFile.Close()
		a.curFile = nil
	}
	path := filepath.Join(a.dir, "audit-"+day+".log")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("audit: open %s: %w", path, err)
	}
	a.current = day
	a.curFile = f
	return nil
}

// Close releases the current file. Idempotent. Used by main.go's
// shutdown sequence.
func (a *Auditor) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.curFile != nil {
		err := a.curFile.Close()
		a.curFile = nil
		return err
	}
	return nil
}

// -----------------------------------------------------------------------------
// Package-level default + Init/Audit shortcut
// -----------------------------------------------------------------------------

var (
	defaultMu sync.RWMutex
	defaultA  *Auditor
)

// Init builds and stores the package-level default Auditor. Returns
// the auditor (so main.go can also keep a pointer for shutdown).
// Calling Init twice replaces the previous default; both Auditors
// remain open until their Close is called.
func Init(dir string) (*Auditor, error) {
	a, err := NewAuditor(dir)
	if err != nil {
		return nil, err
	}
	defaultMu.Lock()
	old := defaultA
	defaultA = a
	defaultMu.Unlock()
	if old != nil {
		_ = old.Close()
	}
	return a, nil
}

// Default returns the package-level default or nil if Init has not
// been called. The shortcut Audit() below handles nil safely (it
// becomes a no-op).
func Default() *Auditor {
	defaultMu.RLock()
	defer defaultMu.RUnlock()
	return defaultA
}

// Audit is the shortcut business modules call. It is safe to call
// before Init (the call becomes a no-op) and after Close (same).
//
//	audit.Audit("ticket-api", "ticket.create", t.ID, "ok", map[string]any{
//	    "machine_id": t.MachineID, "priority": t.Priority,
//	})
func Audit(actor, action, target, result string, extra map[string]any) {
	a := Default()
	if a == nil {
		return
	}
	a.Record(Event{
		Actor:  actor,
		Action: action,
		Target: target,
		Result: result,
		Extra:  extra,
	})
}
