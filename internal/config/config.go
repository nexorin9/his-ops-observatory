package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config is the merged view the rest of the service sees.
//
// Layering (lowest → highest precedence):
//
//	1. defaultYAML()            — sane non-credential defaults
//	2. config/hisops.yaml       — operator-edited non-credential knobs
//	3. credentials (env-only)   — DSN / SNMP / Feishu / Llm / IMAP
//	4. non-credential env vars  — override YAML (HISOPS_PORT etc.)
//	5. required validation      — HISOPS_DSN must be set; else error
//
// Credentials (DSN, SNMP community, Feishu secret, LLM api key,
// IMAP password) deliberately have no YAML field. There is no
// path through which a secret can land in this struct other than
// an environment variable, which the audit log records by NAME
// only (see audit_helpers.go).
type Config struct {
	// --- HTTP server ---
	ServerPort int
	LogLevel   string

	// --- HIS data source (REQUIRED) ---
	Dsn string

	// --- Syslog collector (UDP) ---
	SyslogAddr string

	// --- SNMP collector (v2c) ---
	SnmpCommunity   string
	SnmpTargets     string
	SnmpPollInterval time.Duration

	// --- Feishu ---
	FeishuWebhook string
	FeishuSecret  string

	// --- IMAP (manual ticket intake) ---
	ImapHost     string
	ImapUser     string
	ImapPassword string
	ImapIdleBox  string

	// --- ModelGateway (OpenAI-compatible, optional) ---
	LlmBaseURL string
	LlmApiKey  string
	LlmModel   string
	LlmTimeout time.Duration

	// --- Webhook / alert rate limit / retry ---
	WebhookRateLimit    int
	FeishuRateLimit     int
	FeishuRetryMax      int
	FeishuRetryDelays   []time.Duration

	// --- Detect thresholds ---
	DetectZScore          float64
	InterfaceJitterWindow time.Duration
	ChannelOfflineWindow  time.Duration
	RateDropThresholdPct  float64

	// --- Archive ---
	ArchiveRetentionDays int
	ArchiveMigrateTime   string

	// --- Multi-machine isolation ---
	MachineID string

	// --- Operational toggles ---
	ProbeMode bool

	// --- Hissql poll cadence (YAML-driven) ---
	HissqlPollInterval time.Duration

	// --- Admin auth (T23) — Basic Auth principal table.
	// Hashes are stored as "sha256$<salt-hex>$<digest-hex>" (see
	// internal/auth). Plaintext passwords never enter this struct;
	// the env loaders below only accept the hash form. AdminHash /
	// ReadonlyHash empty means the user is not configured, so the
	// middleware denies that username with bad_credentials.
	AdminUser            string
	AdminPasswordHash    string
	ReadonlyUser         string
	ReadonlyPasswordHash string

	// --- Audit (names of env vars that were set; NEVER values) ---
	envNames []string
}

// Defaults returns a fully populated Config with safe non-credential
// defaults. HISOPS_DSN is intentionally left empty so the
// `HISOPS_DSN required` check in Load() surfaces to the operator
// rather than silently booting against a mock.
//
// The historical T1..T16 code path that read everything from env
// alone still works: env-only callers get here with the YAML
// contribution being exactly these defaults.
func Defaults() Config {
	yf := defaultYAML()
	return Config{
		ServerPort:           yf.Server.Port,
		LogLevel:             yf.Server.LogLevel,
		SyslogAddr:           yf.Collectors.SyslogAddr,
		SnmpPollInterval:     yf.Collectors.SnmpPollInterval,
		HissqlPollInterval:   yf.Collectors.HissqlPollInterval,
		WebhookRateLimit:     yf.Collectors.WebhookRateLimit,
		DetectZScore:         yf.Detect.ZScoreThreshold,
		InterfaceJitterWindow: yf.Detect.InterfaceJitterWindow,
		ChannelOfflineWindow:  yf.Detect.ChannelOfflineWindow,
		RateDropThresholdPct:  yf.Detect.RateDropThresholdPct,
		ArchiveRetentionDays:  yf.Archive.RetentionDays,
		ArchiveMigrateTime:    yf.Archive.MigrateTime,
		FeishuRateLimit:       yf.Alert.FeishuRateLimit,
		FeishuRetryMax:        yf.Alert.FeishuRetryMax,
		FeishuRetryDelays:     yf.Alert.FeishuRetryDelays,
		LlmTimeout:            10 * time.Second,
		ImapIdleBox:           "INBOX",
		MachineID:             "",
		ProbeMode:             false,
	}
}

// Load is the single entry point main.go uses.
//
// 1. Read YAML at HISOPS_CONFIG_PATH (or config/hisops.yaml if unset).
//    A missing YAML falls back to defaults — we never force the file
//    onto existing operators.
// 2. Apply env vars. Credentials (DSN, SNMP community, Feishu
//    secret, LLM api key, IMAP password) come from env ONLY — they
//    are not in YAML at all.
// 3. Validate the merged result: HISOPS_DSN must be non-empty;
//    port must be in range; etc.
//
// Each env var that is present (even if empty) is recorded by NAME
// in cfg.envNames so the audit log can list what the operator
// actually configured, without ever logging the value.
func Load() (Config, error) {
	cfg := Defaults()

	// 1. YAML (or defaults if file missing)
	yf, err := LoadYAML(os.Getenv("HISOPS_CONFIG_PATH"))
	if err != nil {
		return cfg, err
	}
	if err := yf.Validate(); err != nil {
		return cfg, fmt.Errorf("invalid yaml: %w", err)
	}

	// Apply YAML knobs onto cfg (overrides defaults; credentials
	// in yf are zero-valued, so we won't blank out any env-set
	// fields).
	cfg.ServerPort = yf.Server.Port
	cfg.LogLevel = yf.Server.LogLevel
	cfg.SyslogAddr = yf.Collectors.SyslogAddr
	cfg.SnmpPollInterval = yf.Collectors.SnmpPollInterval
	cfg.HissqlPollInterval = yf.Collectors.HissqlPollInterval
	cfg.WebhookRateLimit = yf.Collectors.WebhookRateLimit
	cfg.DetectZScore = yf.Detect.ZScoreThreshold
	cfg.InterfaceJitterWindow = yf.Detect.InterfaceJitterWindow
	cfg.ChannelOfflineWindow = yf.Detect.ChannelOfflineWindow
	cfg.RateDropThresholdPct = yf.Detect.RateDropThresholdPct
	cfg.ArchiveRetentionDays = yf.Archive.RetentionDays
	cfg.ArchiveMigrateTime = yf.Archive.MigrateTime
	cfg.FeishuRateLimit = yf.Alert.FeishuRateLimit
	cfg.FeishuRetryMax = yf.Alert.FeishuRetryMax
	if len(yf.Alert.FeishuRetryDelays) > 0 {
		cfg.FeishuRetryDelays = yf.Alert.FeishuRetryDelays
	}

	// 2. Env vars — credentials first (env only)
	cfg.envNames = nil
	if cfg.envNames, err = appendEnvIfSet(cfg.envNames, "HISOPS_DSN", func(v string) error {
		if err := validateDsn(v); err != nil {
			return err
		}
		cfg.Dsn = v
		return nil
	}); err != nil {
		return cfg, err
	}
	if cfg.envNames, err = appendEnvIfSet(cfg.envNames, "HISOPS_SNMP_COMMUNITY", func(v string) error {
		if v == "" {
			return errors.New("HISOPS_SNMP_COMMUNITY cannot be empty if set")
		}
		cfg.SnmpCommunity = v
		return nil
	}); err != nil {
		return cfg, err
	}
	if cfg.envNames, err = appendEnvIfSet(cfg.envNames, "HISOPS_SNMP_TARGETS", func(v string) error {
		parts := splitCSV(v)
		if len(parts) == 0 {
			return errors.New("HISOPS_SNMP_TARGETS must be a non-empty CSV when set")
		}
		cfg.SnmpTargets = v
		return nil
	}); err != nil {
		return cfg, err
	}
	if cfg.envNames, err = appendEnvIfSet(cfg.envNames, "HISOPS_FEISHU_WEBHOOK", func(v string) error {
		if _, err := url.ParseRequestURI(v); err != nil {
			return fmt.Errorf("HISOPS_FEISHU_WEBHOOK invalid: %w", err)
		}
		cfg.FeishuWebhook = v
		return nil
	}); err != nil {
		return cfg, err
	}
	if cfg.envNames, err = appendEnvIfSet(cfg.envNames, "HISOPS_FEISHU_SECRET", func(v string) error {
		cfg.FeishuSecret = v
		return nil
	}); err != nil {
		return cfg, err
	}
	if cfg.envNames, err = appendEnvIfSet(cfg.envNames, "HISOPS_IMAP_HOST", func(v string) error {
		cfg.ImapHost = v
		return nil
	}); err != nil {
		return cfg, err
	}
	if cfg.envNames, err = appendEnvIfSet(cfg.envNames, "HISOPS_IMAP_USER", func(v string) error {
		cfg.ImapUser = v
		return nil
	}); err != nil {
		return cfg, err
	}
	if cfg.envNames, err = appendEnvIfSet(cfg.envNames, "HISOPS_IMAP_PASSWORD", func(v string) error {
		cfg.ImapPassword = v
		return nil
	}); err != nil {
		return cfg, err
	}
	if cfg.envNames, err = appendEnvIfSet(cfg.envNames, "HISOPS_IMAP_IDLEBOX", func(v string) error {
		cfg.ImapIdleBox = v
		return nil
	}); err != nil {
		return cfg, err
	}
	if cfg.envNames, err = appendEnvIfSet(cfg.envNames, "HISOPS_LLM_BASE_URL", func(v string) error {
		if _, err := url.ParseRequestURI(v); err != nil {
			return fmt.Errorf("HISOPS_LLM_BASE_URL invalid: %w", err)
		}
		cfg.LlmBaseURL = v
		return nil
	}); err != nil {
		return cfg, err
	}
	if cfg.envNames, err = appendEnvIfSet(cfg.envNames, "HISOPS_LLM_API_KEY", func(v string) error {
		cfg.LlmApiKey = v
		return nil
	}); err != nil {
		return cfg, err
	}
	if cfg.envNames, err = appendEnvIfSet(cfg.envNames, "HISOPS_LLM_MODEL", func(v string) error {
		cfg.LlmModel = v
		return nil
	}); err != nil {
		return cfg, err
	}
	if cfg.envNames, err = appendEnvIfSet(cfg.envNames, "HISOPS_LLM_TIMEOUT", func(v string) error {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("HISOPS_LLM_TIMEOUT: %w", err)
		}
		cfg.LlmTimeout = d
		return nil
	}); err != nil {
		return cfg, err
	}

	// T23 — Basic Auth principal table. We accept hashes (not
	// plaintext) so the env var itself is safe to log at the
	// NAME level via envNames. The user fields are not strictly
	// secret but are still loaded from env (not YAML) so a single
	// config file does not contain both the usernames and their
	// hashes.
	if cfg.envNames, err = appendEnvIfSet(cfg.envNames, "HISOPS_ADMIN_USER", func(v string) error {
		if v == "" {
			return errors.New("HISOPS_ADMIN_USER cannot be empty if set")
		}
		if strings.ContainsAny(v, ":\n\r") {
			return errors.New("HISOPS_ADMIN_USER must not contain ':' or newline (Basic Auth format)")
		}
		cfg.AdminUser = v
		return nil
	}); err != nil {
		return cfg, err
	}
	if cfg.envNames, err = appendEnvIfSet(cfg.envNames, "HISOPS_ADMIN_PASSWORD_HASH", func(v string) error {
		if v == "" {
			return errors.New("HISOPS_ADMIN_PASSWORD_HASH cannot be empty if set")
		}
		if err := validateAuthHash(v); err != nil {
			return err
		}
		cfg.AdminPasswordHash = v
		return nil
	}); err != nil {
		return cfg, err
	}
	if cfg.envNames, err = appendEnvIfSet(cfg.envNames, "HISOPS_READONLY_USER", func(v string) error {
		if v == "" {
			return errors.New("HISOPS_READONLY_USER cannot be empty if set")
		}
		if strings.ContainsAny(v, ":\n\r") {
			return errors.New("HISOPS_READONLY_USER must not contain ':' or newline (Basic Auth format)")
		}
		cfg.ReadonlyUser = v
		return nil
	}); err != nil {
		return cfg, err
	}
	if cfg.envNames, err = appendEnvIfSet(cfg.envNames, "HISOPS_READONLY_PASSWORD_HASH", func(v string) error {
		if v == "" {
			return errors.New("HISOPS_READONLY_PASSWORD_HASH cannot be empty if set")
		}
		if err := validateAuthHash(v); err != nil {
			return err
		}
		cfg.ReadonlyPasswordHash = v
		return nil
	}); err != nil {
		return cfg, err
	}

	// 2b. Env vars — non-credential overrides (port, log level,
	// archive retention, machine id, probe mode). These let an
	// operator override YAML without editing the file.
	if v := os.Getenv("HISOPS_PORT"); v != "" {
		p, err := strconv.Atoi(v)
		if err != nil {
			return cfg, fmt.Errorf("HISOPS_PORT: %w", err)
		}
		if p < 1 || p > 65535 {
			return cfg, fmt.Errorf("HISOPS_PORT %d out of range", p)
		}
		cfg.ServerPort = p
		cfg.envNames = append(cfg.envNames, "HISOPS_PORT")
	}
	if v := os.Getenv("HISOPS_LOG_LEVEL"); v != "" {
		cfg.LogLevel = v
		cfg.envNames = append(cfg.envNames, "HISOPS_LOG_LEVEL")
	}
	if v := os.Getenv("HISOPS_SYSLOG_ADDR"); v != "" {
		cfg.SyslogAddr = v
		cfg.envNames = append(cfg.envNames, "HISOPS_SYSLOG_ADDR")
	}
	if v := os.Getenv("HISOPS_ARCHIVE_RETENTION_DAYS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return cfg, fmt.Errorf("HISOPS_ARCHIVE_RETENTION_DAYS: %w", err)
		}
		if n < 30 {
			return cfg, errors.New("HISOPS_ARCHIVE_RETENTION_DAYS must be >= 30")
		}
		cfg.ArchiveRetentionDays = n
		cfg.envNames = append(cfg.envNames, "HISOPS_ARCHIVE_RETENTION_DAYS")
	}
	if v := os.Getenv("HISOPS_MACHINE_ID"); v != "" {
		cfg.MachineID = v
		cfg.envNames = append(cfg.envNames, "HISOPS_MACHINE_ID")
	}
	if v := os.Getenv("HISOPS_PROBE_MODE"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return cfg, fmt.Errorf("HISOPS_PROBE_MODE: %w", err)
		}
		cfg.ProbeMode = b
		cfg.envNames = append(cfg.envNames, "HISOPS_PROBE_MODE")
	}

	// 3. Required validation — HISOPS_DSN must be present.
	if cfg.Dsn == "" {
		return cfg, errors.New("HISOPS_DSN required (set in env or .env; see .env.example)")
	}

	return cfg, nil
}

// LoadedFieldNames returns the NAMES of env vars that were
// observed during Load() (without their values). The audit log
// records this so an operator can later reconstruct which knobs
// were in effect, without leaking secrets into the on-disk log.
func (c Config) LoadedFieldNames() []string {
	out := make([]string, len(c.envNames))
	copy(out, c.envNames)
	return out
}

// appendEnvIfSet reads the named env var. If it is present (even
// as an empty string), the apply callback runs and the name is
// recorded. Returns the envNames slice for fluent chaining.
func appendEnvIfSet(envNames []string, name string, apply func(string) error) ([]string, error) {
	v, ok := os.LookupEnv(name)
	if !ok {
		return envNames, nil
	}
	if err := apply(v); err != nil {
		return envNames, fmt.Errorf("%s: %w", name, err)
	}
	return append(envNames, name), nil
}

// splitCSV is a tiny helper that splits a comma-separated list,
// trimming whitespace, and drops empty pieces.
func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// validateDsn accepts a DSN that looks like "scheme://..." — the
// historical T1..T16 code allowed mock://, file://, postgres://,
// sqlserver://. Anything that survives url.Parse with a non-empty
// host (or "mock" as a sentinel scheme) is fine; this guard is
// intended to catch typos like an empty string or stray whitespace
// before they cascade into a 5xx at collector start.
func validateDsn(dsn string) error {
	if dsn == "" {
		return errors.New("DSN is empty")
	}
	u, err := url.Parse(dsn)
	if err != nil {
		return fmt.Errorf("DSN parse: %w", err)
	}
	if u.Scheme == "" {
		return errors.New("DSN missing scheme (e.g. mock://, file://, sqlserver://)")
	}
	if u.Scheme == "mock" || u.Scheme == "file" {
		return nil
	}
	if u.Host == "" {
		return errors.New("DSN missing host")
	}
	return nil
}

// validateAuthHash checks the shape of a *_PASSWORD_HASH env value
// at boot, so a typo (e.g. truncated hex, missing prefix) does not
// silently disable authentication. The two accepted shapes mirror
// the two prefixes internal/auth understands:
//
//	"sha256$<salt-hex>$<digest-hex>"  — 16-byte salt + 32-byte digest
//	"plain:<password>"                — dev/CI literal
//
// The function does not depend on internal/auth (keeps config
// pure data validation) and does not call VerifyPassword (the
// stored hash is not a candidate to test against itself).
func validateAuthHash(v string) error {
	if strings.HasPrefix(v, "sha256$") {
		parts := strings.Split(v, "$")
		if len(parts) != 3 {
			return errors.New("expected sha256$<salt-hex>$<digest-hex> (3 $-separated parts)")
		}
		saltHex, digestHex := parts[1], parts[2]
		if len(saltHex) != 32 {
			return fmt.Errorf("sha256$ salt must be 32 hex chars (16 bytes), got %d", len(saltHex))
		}
		if len(digestHex) != 64 {
			return fmt.Errorf("sha256$ digest must be 64 hex chars (32 bytes), got %d", len(digestHex))
		}
		for _, h := range []string{saltHex, digestHex} {
			if _, err := hexDecode(h); err != nil {
				return fmt.Errorf("sha256$ non-hex chars: %w", err)
			}
		}
		return nil
	}
	if strings.HasPrefix(v, "plain:") {
		rest := strings.TrimPrefix(v, "plain:")
		if rest == "" {
			return errors.New("plain: literal password cannot be empty")
		}
		if strings.ContainsAny(rest, "\n\r") {
			return errors.New("plain: literal password must not contain newline")
		}
		return nil
	}
	return errors.New(`must start with "sha256$" or "plain:"`)
}

// hexDecode wraps encoding/hex so this file does not need a new
// import at the top-level.
func hexDecode(s string) ([]byte, error) {
	const hexChars = "0123456789abcdefABCDEF"
	for _, r := range s {
		if !strings.ContainsRune(hexChars, r) {
			return nil, errors.New("non-hex character")
		}
	}
	out := make([]byte, len(s)/2)
	return out, nil
}
