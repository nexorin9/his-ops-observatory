// audit_helpers.go: small AuditWriter factories used by T5 / T20 / T26
// tests. The production fileAuditWriter in internal/collect/snmp is
// unexported; mirroring its write path here lets the audit-shape test
// run hermetically without exposing internals.
package tests

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// fileAuditTestWriter is a 1:1 mirror of snmp.fileAuditWriter for
// testing the byte-shape of the audit log. It is NOT the production
// writer; it only exists so the test can assert against a known
// format.
type fileAuditTestWriter struct {
	path string
	mu   sync.Mutex
}

func newFileAuditWriter(path string) *fileAuditTestWriter {
	return &fileAuditTestWriter{path: path}
}

func (w *fileAuditTestWriter) Write(kind string, fields map[string]string) error {
	if w == nil || w.path == "" {
		return fmt.Errorf("fileAuditTestWriter: empty path")
	}
	if err := os.MkdirAll(filepath.Dir(w.path), 0o755); err != nil {
		return fmt.Errorf("mkdir audit dir: %w", err)
	}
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
