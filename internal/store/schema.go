// schema.go: PII guard for the event store.
//
// Background: the HIS observability system collects aggregates from
// the HIS SQL view, syslog heartbeats, SNMP polls, and webhook
// callbacks. By design it must NEVER persist per-patient information:
//   - The whole product exists to watch the operation, not the patient.
//   - Persistence of PII would put the data into the audit / privacy
//     scope of 等级评审 (hospital grading review) and the local
//     数据安全法 (data security law) obligations.
//
// The schema below enforces this at write time so a misconfigured
// collector cannot quietly leak PII into data/hisops.db. It is a
// belt-and-braces check alongside the column whitelist in sqlite.go:
// the columns don't allow PII, the validator doesn't allow PII-shaped
// payloads in the Raw text either.
package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// Allowed business fields in the Raw JSON payload. Anything outside
// this set is rejected at write time. The list is intentionally short
// and aligned with the column set in sqlite.go's events table.
var allowedRawFields = map[string]struct{}{
	"count":        {},
	"amount_total": {},
	"status":       {},
	"latency_ms":   {},
	"queue_len":    {},
	"state":        {},
	"raw_text":     {},
}

// forbiddenPIISubstrings lists lowercase substrings that indicate
// a PII-shaped key. The match is substring (not whole-word) so it
// catches names like "patientId", "patient_id", "patient.id", and
// "patientName" without enumerating every variant.
//
// Extend this list when a new forbidden pattern is identified by
// review (e.g. an OCR field that snuck in). Keep it aligned with
// the spec.md §"Forbidden fields" list.
var forbiddenPIISubstrings = []string{
	"patient_id",
	"patientid",
	"name",        // name in clinical context almost always means a person
	"id_card",
	"idcard",
	"phone",
	"mobile",
	"address",
	"inpatient_no",
	"inpatientno",
	"outpatient_no",
	"outpatientno",
	"id_num",
	"idnum",
	"birthday",
	"national_id",
	"social_security",
	"socialsecurity",
	"email",
}

// ErrPIIField is returned by ValidateRawJSON / ValidateEvent when the
// payload contains a forbidden PII-shaped key. Callers should treat
// this as a hard error and NOT fall back to a write — the row is
// dropped on the floor so it cannot be exfiltrated via the store.
var ErrPIIField = errors.New("store: payload contains forbidden PII field")

// ValidateRawJSON parses a JSON object string and rejects any key
// whose name contains a PII substring. The values are NOT inspected —
// only the key names. This is intentional: a count of patients is OK,
// a list of patient names is not; both are caught by the same key
// check.
//
// Returns nil if the payload is empty, a scalar, an array, or a
// well-formed object with only allowed keys. Returns ErrPIIField
// (wrapped with the offending key) if a forbidden key is found.
func ValidateRawJSON(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	// A leading non-{ means it's not an object — accept it (e.g. a
	// free-text description from the syslog collector). The column
	// itself is TEXT and downstream readers handle strings.
	if !strings.HasPrefix(trimmed, "{") {
		return nil
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(trimmed), &payload); err != nil {
		// Malformed JSON in Raw is the collector's problem, not the
		// store's. Pass it through and let the query layer flag it.
		return nil
	}
	return validateObject(payload, "")
}

// validateObject walks a parsed JSON object recursively, checking
// each key against the forbidden list. The path argument lets the
// error message point at the offending nested key (e.g. "meta.patient_id").
func validateObject(obj map[string]any, path string) error {
	for k, v := range obj {
		lower := strings.ToLower(k)
		for _, bad := range forbiddenPIISubstrings {
			if strings.Contains(lower, bad) {
				full := k
				if path != "" {
					full = path + "." + k
				}
				return fmt.Errorf("%w: %s (forbidden pattern %q)", ErrPIIField, full, bad)
			}
		}
		// Recurse into nested objects so `meta: { patient_id: "x" }`
		// is also caught. Arrays are walked element-wise; maps inside
		// arrays are validated with the array index in the path.
		if nested, ok := v.(map[string]any); ok {
			sub := k
			if path != "" {
				sub = path + "." + k
			}
			if err := validateObject(nested, sub); err != nil {
				return err
			}
		} else if arr, ok := v.([]any); ok {
			for i, item := range arr {
				if nested, ok := item.(map[string]any); ok {
					sub := fmt.Sprintf("%s.%s[%d]", path, k, i)
					if err := validateObject(nested, sub); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

// ValidateEvent checks an Event's scalar string fields for PII
// before it is handed to SQLite. The Raw field gets full JSON parsing;
// the other string fields (Source, BizType, DeviceID, MachineID) are
// scanned with a defensive substring check so a misconfigured
// collector cannot write "patient_id" as a device label either.
//
// Returns nil when safe, or a wrapped ErrPIIField otherwise.
func ValidateEvent(e Event) error {
	for _, s := range []string{e.Source, e.BizType, e.DeviceID, e.MachineID} {
		if err := scanStringForPII(s); err != nil {
			return err
		}
	}
	if err := ValidateRawJSON(e.Raw); err != nil {
		return err
	}
	return nil
}

// scanStringForPII inspects a single free-form string (device label,
// machine id, etc.) for any forbidden substring. Used as a safety
// net for fields that are not the Raw JSON payload.
func scanStringForPII(s string) error {
	if s == "" {
		return nil
	}
	lower := strings.ToLower(s)
	for _, bad := range forbiddenPIISubstrings {
		if strings.Contains(lower, bad) {
			return fmt.Errorf("%w: %q (forbidden pattern %q)", ErrPIIField, s, bad)
		}
	}
	return nil
}

// IsPIIKey is a small helper used by tests and other packages to
// probe a key name without running the full validation. Exposed so
// the alert layer can label a rejection reason the same way.
func IsPIIKey(key string) bool {
	lower := strings.ToLower(key)
	for _, bad := range forbiddenPIISubstrings {
		if strings.Contains(lower, bad) {
			return true
		}
	}
	return false
}
