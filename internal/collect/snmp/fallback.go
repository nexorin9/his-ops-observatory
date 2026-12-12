// fallback.go: the in-process audit writer used by the SNMP collector
// when it transitions into or out of Degraded (syslog-only) mode.
//
// This lives in the snmp package for T5 (it has a single caller and a
// single writer contract). T20+ will move it to a dedicated
// internal/audit package once the web admin UI also needs to write
// entries.
package snmp

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// fileAuditWriter is the default AuditWriter implementation. It writes
// one JSON object per line to a local file. The directory is created
// lazily on first write so the binary can boot on a clean volume.
type fileAuditWriter struct {
	path string
	mu   sync.Mutex
}

// Write appends one audit entry as a single JSON line. Fields are
// sorted by key for deterministic output so the test fixtures and the
// README's "审计链" 样本 are byte-stable.
func (w *fileAuditWriter) Write(kind string, fields map[string]string) error {
	if w == nil || w.path == "" {
		return fmt.Errorf("fileAuditWriter: empty path")
	}
	if err := os.MkdirAll(filepath.Dir(w.path), 0o755); err != nil {
		return fmt.Errorf("mkdir audit dir: %w", err)
	}
	// Compose the entry with a fixed key order: ts, kind, then the
	// sorted field map. ts first so the file is naturally chronologically
	// readable.
	entry := make(map[string]any, 2+len(fields))
	entry["ts"] = time.Now().UTC().Format(time.RFC3339Nano)
	entry["kind"] = kind
	keys := make([]string, 0, len(fields))
	for k := range fields {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		entry[k] = fields[k]
	}
	buf, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("marshal audit: %w", err)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	f, err := os.OpenFile(w.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("open audit file: %w", err)
	}
	defer f.Close()
	if _, err := f.Write(append(buf, '\n')); err != nil {
		return fmt.Errorf("write audit file: %w", err)
	}
	return nil
}
