// Package collect — machine_id.go: centralized machine-id resolver for
// multi-host deployments.
//
// Background (T21):
//   - Hospital information departments often run two parallel service
//     instances (main room + backup room, or two data centers for
//     disaster-recovery drills). Both poll the same HIS view at the
//     same cadence. Without per-host tagging, the two instances would
//     race on the same composite UNIQUE key and silently shadow each
//     other's events.
//   - The fix: every event carries a `machine_id` field. The Store's
//     composite UNIQUE key now starts with machine_id, so each host
//     keeps its own dedup namespace. The dashboard's /api/events and
//     /api/audit endpoints accept ?machine_id= to scope the response.
//
// Resolution order (first non-empty wins):
//
//	1. HISOPS_MACHINE_ID env var (operator-set; explicit, recommended)
//	2. os.Hostname() (always available; useful for dev / CI)
//
// The result is cached after the first call so the hot path (every
// Event constructed by the collectors) does not pay for env / syscall
// lookups on each tick.
package collect

import (
	"os"
	"sync"
)

// EnvMachineID is the operator-facing env var name. Centralized here
// so config.go and main.go agree on the spelling and case.
const EnvMachineID = "HISOPS_MACHINE_ID"

// unknownMachine is a sentinel returned when neither env nor hostname
// yields a value. In practice os.Hostname() always returns a non-empty
// string on the platforms we ship to, so this branch is defense-in-
// depth for containers that strip HOSTNAME.
const unknownMachine = "unknown-host"

var (
	machineOnce sync.Once
	machineID   string
)

// Resolve returns the machine id for the current process. First call
// reads HISOPS_MACHINE_ID (if set and non-empty) and falls back to
// os.Hostname(). The result is cached; subsequent calls are O(1).
//
// Empty / whitespace-only env values are treated as "not set" so a
// stray `HISOPS_MACHINE_ID=` does not blank the hostname fallback.
func Resolve() string {
	machineOnce.Do(resolveOnce)
	return machineID
}

func resolveOnce() {
	if v, ok := os.LookupEnv(EnvMachineID); ok {
		// Trim spaces defensively. Operators sometimes paste
		// "  room-A " with surrounding whitespace from a config
		// file; we don't want a literal space to sneak into the
		// dedup namespace.
		if trimmed := trimSpaces(v); trimmed != "" {
			machineID = trimmed
			return
		}
	}
	if h, err := os.Hostname(); err == nil {
		if trimmed := trimSpaces(h); trimmed != "" {
			machineID = trimmed
			return
		}
	}
	machineID = unknownMachine
}

// Reset is for tests only. Production code MUST NOT call this — the
// machine id is intentionally a process-lifetime constant so the
// collectors' per-(machine_id, source, device_id) seq space stays
// stable across the lifetime of a host. Tests use it to clear the
// cache after re-setting the env var.
func Reset() {
	machineOnce = sync.Once{}
	machineID = ""
}

// trimSpaces is a local copy of strings.TrimSpace to keep this
// package's import list minimal (no "strings" import; matches the
// style of the other tiny helpers in this directory).
func trimSpaces(s string) string {
	start, end := 0, len(s)
	for start < end {
		c := s[start]
		if c != ' ' && c != '\t' && c != '\n' && c != '\r' {
			break
		}
		start++
	}
	for end > start {
		c := s[end-1]
		if c != ' ' && c != '\t' && c != '\n' && c != '\r' {
			break
		}
		end--
	}
	return s[start:end]
}
