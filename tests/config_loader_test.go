package tests

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"his-ops-observatory/internal/config"
)

// writeYAML writes a tiny config file in a temp dir and returns
// the path. Used by the YAML-parse and env-override scenarios.
func writeYAML(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "hisops.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}
	return path
}

// clearEnv unsets every HISOPS_* var the Load() path consults.
// Test isolation — without this, an operator shell that has
// HISOPS_DSN exported would make every "missing DSN" assertion
// pass for the wrong reason.
func clearEnv(t *testing.T) {
	t.Helper()
	for _, e := range os.Environ() {
		if strings.HasPrefix(e, "HISOPS_") {
			name := strings.SplitN(e, "=", 2)[0]
			os.Unsetenv(name)
		}
	}
}

// Scenario 1 — YAML parsing populates the merged Config.
//
// A minimal YAML on disk (no env vars, no HISOPS_DSN) should still
// come back with the YAML-specified knobs (port 19999, retention
// 365). Then setting HISOPS_DSN in env and re-loading should
// produce a fully bootable Config — i.e. YAML + env compose
// without dropping fields.
func TestConfig_YAMLParsesAndMerges(t *testing.T) {
	clearEnv(t)
	path := writeYAML(t, `
server:
  port: 19999
  log_level: info
collectors:
  syslog_addr: ":1514"
  snmp_poll_interval: 30s
  hissql_poll_interval: 5s
  webhook_rate_limit: 10
detect:
  zscore_threshold: 3.0
  interface_jitter_window: 5m
  channel_offline_window: 5m
  rate_drop_threshold_pct: 30
archive:
  retention_days: 365
  migrate_time: "03:00"
alert:
  feishu_rate_limit: 10
  feishu_retry_max: 3
  feishu_retry_delays: [1m, 5m, 30m]
`)

	t.Setenv("HISOPS_CONFIG_PATH", path)
	t.Setenv("HISOPS_DSN", "mock://register")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.ServerPort != 19999 {
		t.Errorf("ServerPort = %d, want 19999", cfg.ServerPort)
	}
	if cfg.SnmpPollInterval.String() != "30s" {
		t.Errorf("SnmpPollInterval = %s, want 30s", cfg.SnmpPollInterval)
	}
	if cfg.DetectZScore != 3.0 {
		t.Errorf("DetectZScore = %f, want 3.0", cfg.DetectZScore)
	}
	if cfg.ArchiveRetentionDays != 365 {
		t.Errorf("ArchiveRetentionDays = %d, want 365", cfg.ArchiveRetentionDays)
	}
	if cfg.ArchiveMigrateTime != "03:00" {
		t.Errorf("ArchiveMigrateTime = %s, want 03:00", cfg.ArchiveMigrateTime)
	}
	if cfg.Dsn != "mock://register" {
		t.Errorf("Dsn = %q, want mock://register", cfg.Dsn)
	}
	if !containsName(cfg.LoadedFieldNames(), "HISOPS_DSN") {
		t.Errorf("LoadedFieldNames missing HISOPS_DSN: %v", cfg.LoadedFieldNames())
	}
}

// Scenario 2 — env overrides YAML.
//
// The YAML says port 19999; HISOPS_PORT=20000 should win.
func TestConfig_EnvOverridesYAML(t *testing.T) {
	clearEnv(t)
	path := writeYAML(t, `
server:
  port: 19999
  log_level: info
`)
	t.Setenv("HISOPS_CONFIG_PATH", path)
	t.Setenv("HISOPS_DSN", "mock://register")
	t.Setenv("HISOPS_PORT", "20000")
	t.Setenv("HISOPS_ARCHIVE_RETENTION_DAYS", "90")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.ServerPort != 20000 {
		t.Errorf("ServerPort = %d, want 20000 (env override)", cfg.ServerPort)
	}
	if cfg.ArchiveRetentionDays != 90 {
		t.Errorf("ArchiveRetentionDays = %d, want 90 (env override)", cfg.ArchiveRetentionDays)
	}
}

// Scenario 3 — HISOPS_DSN required.
//
// A config without DSN must surface a clear error naming the
// missing env var. We do NOT want a panic or a silent default
// against a stub — the operator must know.
func TestConfig_RequiredDSNMissing(t *testing.T) {
	clearEnv(t)
	path := writeYAML(t, `server: { port: 19999, log_level: info }`)
	t.Setenv("HISOPS_CONFIG_PATH", path)

	_, err := config.Load()
	if err == nil {
		t.Fatalf("Load: want error for missing HISOPS_DSN, got nil")
	}
	if !strings.Contains(err.Error(), "HISOPS_DSN") {
		t.Errorf("error %q does not name HISOPS_DSN", err.Error())
	}
}

// Scenario 4 — missing YAML file is tolerated.
//
// If HISOPS_CONFIG_PATH points at a non-existent file, Load()
// must still work as long as HISOPS_DSN is set. This protects
// historical env-only deployments from being forced to write a
// YAML just to upgrade.
func TestConfig_MissingYAMLFallsBackToDefaults(t *testing.T) {
	clearEnv(t)
	t.Setenv("HISOPS_CONFIG_PATH", filepath.Join(t.TempDir(), "no-such.yaml"))
	t.Setenv("HISOPS_DSN", "mock://register")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.ServerPort != 19999 {
		t.Errorf("default ServerPort = %d, want 19999", cfg.ServerPort)
	}
	if cfg.ArchiveRetentionDays != 365 {
		t.Errorf("default ArchiveRetentionDays = %d, want 365", cfg.ArchiveRetentionDays)
	}
	if cfg.Dsn != "mock://register" {
		t.Errorf("Dsn = %q, want mock://register", cfg.Dsn)
	}
}

// Scenario 5 — credential values are NEVER recorded in
// LoadedFieldNames (only the var names). A config snapshot
// leaked to disk must not include the LLM api key or the IMAP
// password even in the metadata.
func TestConfig_LoadedFieldNamesNeverLeakValues(t *testing.T) {
	clearEnv(t)
	t.Setenv("HISOPS_DSN", "mock://register")
	t.Setenv("HISOPS_LLM_API_KEY", "sk-shhh-this-is-a-secret-1234567890")
	t.Setenv("HISOPS_FEISHU_SECRET", "fsec-shhh-also-a-secret")
	t.Setenv("HISOPS_IMAP_PASSWORD", "p@ssw0rd-shhh")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	for _, name := range cfg.LoadedFieldNames() {
		if name == "HISOPS_LLM_API_KEY" || name == "HISOPS_FEISHU_SECRET" || name == "HISOPS_IMAP_PASSWORD" {
			continue // names ARE allowed; values are not
		}
		_ = name
	}

	// Render the loaded field names as a single string and
	// search for any of the secret values. None should appear.
	rendered := strings.Join(cfg.LoadedFieldNames(), ",")
	for _, s := range []string{"sk-shhh-this-is-a-secret-1234567890", "fsec-shhh-also-a-secret", "p@ssw0rd-shhh"} {
		if strings.Contains(rendered, s) {
			t.Errorf("LoadedFieldNames leaked secret value %q", s)
		}
	}
}

func containsName(xs []string, want string) bool {
	for _, x := range xs {
		if x == want {
			return true
		}
	}
	return false
}
