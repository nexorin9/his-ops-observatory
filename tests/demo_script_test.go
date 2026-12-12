// Package tests — demo_script_test.go: T30 acceptance.
//
// demo.sh is a one-shot end-to-end smoke runner. The test here keeps the
// contract simple on purpose:
//
//  1. bash -n demo.sh           — static syntax check, no execution
//  2. bash demo.sh              — full run with mock DSN, expecting exit 0
//  3. (optional) probe the three acceptance endpoints if the service
//     is still up at the end of the run, so the failing case points
//     at which verification step broke.
//
// Run with:
//   cd his-ops-observatory
//   go test ./tests/... -run TestDemoScript -v
//   go test ./tests/... -run TestDemoScript -short -v   # skip full run
package tests

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// projectRootFromTest returns the absolute path of the repository root
// (one level above the tests/ package). The demo script lives there.
func projectRootFromTest(t *testing.T) string {
	t.Helper()
	// tests/demo_script_test.go is at <root>/tests/. Resolve its directory
	// and walk up one level.
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	// When `go test ./tests/...` runs, the package working directory is
	// the package directory itself (…/tests). Going up one reaches the
	// module root where demo.sh and hisops.exe live.
	root := filepath.Dir(wd)
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("go.mod not found at %s; test must be run from module root", root)
	}
	return root
}

// TestDemoScript_BashSyntax is the cheap static check: it must always
// pass even when the service cannot run (CI without a HIS backend).
// Catches unmatched quotes, stray backticks, missing `then`/`fi`.
func TestDemoScript_BashSyntax(t *testing.T) {
	root := projectRootFromTest(t)
	demo := filepath.Join(root, "demo.sh")
	if _, err := os.Stat(demo); err != nil {
		t.Fatalf("demo.sh missing at %s: %v", demo, err)
	}
	cmd := exec.Command("bash", "-n", demo)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("bash -n %s failed: %v\n%s", demo, err, out)
	}
	t.Logf("bash -n %s: OK", demo)
}

// TestDemoScript_FullRun drives demo.sh end-to-end and verifies it
// exits 0. The script itself checks /api/events (>=10), /api/health
// (overall_score in [0,100]) and /api/weekly-draft (Markdown header),
// so a non-zero exit is sufficient evidence that one of those failed.
func TestDemoScript_FullRun(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping full demo run in -short mode")
	}
	root := projectRootFromTest(t)
	demo := filepath.Join(root, "demo.sh")

	// Wipe any stale data/ first so the run starts from a known state.
	dataDir := filepath.Join(root, "data")
	for _, p := range []string{
		filepath.Join(dataDir, "hisops.db"),
		filepath.Join(dataDir, "hisops.db-shm"),
		filepath.Join(dataDir, "hisops.db-wal"),
		filepath.Join(dataDir, "alert_queue.db"),
		filepath.Join(dataDir, "tickets.db"),
		filepath.Join(dataDir, "incidents.db"),
		filepath.Join(dataDir, "learn-smoke.db"),
	} {
		_ = os.Remove(p)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", demo)
	cmd.Dir = root
	cmd.Env = append(os.Environ(),
		"HISOPS_PORT=29999", // avoid stomping on a long-running 19999
		"KEEP_DB=1",         // let the test inspect post-run state if needed
	)
	out, err := cmd.CombinedOutput()
	t.Logf("demo.sh output:\n%s", out)
	if err != nil {
		t.Fatalf("demo.sh exited non-zero: %v", err)
	}

	// Quick re-probe of the three acceptance endpoints in case the test
	// machine is fast enough that the service is still up after the
	// graceful-shutdown window. This is best-effort: the script's own
	// exit code is the authoritative verdict.
	port := os.Getenv("HISOPS_PORT")
	if port == "" {
		port = "19999"
	}
	probe := func(path string) string {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:"+port+path, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return ""
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return ""
		}
		b, _ := io.ReadAll(resp.Body)
		return string(b)
	}
	if body := probe("/api/events"); body != "" {
		var arr []json.RawMessage
		_ = json.Unmarshal([]byte(body), &arr)
		t.Logf("post-run /api/events: %d rows", len(arr))
		if len(arr) < 10 {
			t.Logf("warn: post-run /api/events has %d rows (<10). service may have shut down already.", len(arr))
		}
	}
	if body := probe("/api/health"); body != "" {
		t.Logf("post-run /api/health: %s", strings.TrimSpace(body))
	}
	if body := probe("/api/weekly-draft"); body != "" {
		hasHeader := strings.HasPrefix(strings.TrimSpace(body), "#")
		t.Logf("post-run /api/weekly-draft markdown header: %v", hasHeader)
	}
}
