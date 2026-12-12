// Package tests — archive_helpers.go: small I/O helpers shared by the
// archive (T12) tests. Kept in their own file so the audit_helpers.go
// surface stays untouched and the helpers can grow without churning the
// other test files.
package tests

import (
	"bufio"
	"bytes"
	"io"
	"os"
	"sync"
	"testing"
)

// threadSafeBuffer is an io.Writer safe for concurrent use. Used to
// capture audit rows from the production audit.Writer (which is itself
// concurrent) without racing the test goroutine that reads back the
// output.
type threadSafeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func newThreadSafeBuffer() *threadSafeBuffer { return &threadSafeBuffer{} }

func (b *threadSafeBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *threadSafeBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// Read makes threadSafeBuffer satisfy io.Reader so the buffer can be
// piped through bufio.Scanner after the audit writer is done emitting.
func (b *threadSafeBuffer) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Read(p)
}

// readAll reads the entire file into memory. Fails the caller only via
// the returned error; tests wrap as needed.
func readAll(path string) ([]byte, error) {
	return os.ReadFile(path)
}

// writeAll writes bytes to path, truncating any existing file.
func writeAll(path string, b []byte) error {
	return os.WriteFile(path, b, 0o644)
}

// readAllLines reads the entire reader and returns its lines split on
// \n. Empty trailing line (from a final \n) is dropped. Fails the
// test if the underlying reader errors.
func readAllLines(t *testing.T, r io.Reader) []string {
	t.Helper()
	var lines []string
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line := sc.Text()
		if line == "" {
			continue
		}
		lines = append(lines, line)
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("scan audit: %v", err)
	}
	return lines
}
