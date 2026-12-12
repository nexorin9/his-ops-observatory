package config

import (
	"errors"
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// YAMLFile mirrors the on-disk config/hisops.yaml. It contains ONLY
// non-credential knobs. Anything that would leak a secret (DSN, SNMP
// community, Feishu webhook secret, LLM api key, IMAP password) is
// deliberately absent from this struct — the operator must supply
// those via environment variables so they never end up in version
// control or in a captured config snapshot.
//
// The 5 sections map directly to the product surface:
//
//	server     — HTTP listener + log verbosity
//	collectors — syslog/snmp/hissql poll cadence + webhook rate cap
//	detect     — z-score jitter / channel offline / rate drop thresholds
//	archive    — cold journald retention + daily fire time
//	alert      — feishu retry + outbound token bucket
//
// All duration fields use the standard Go time.Duration YAML codec
// (5s, 30m, 1h). A mis-spelled unit produces a clear parse error
// instead of silently being read as 0.
type YAMLFile struct {
	Server     ServerConfig     `yaml:"server"`
	Collectors CollectorsConfig `yaml:"collectors"`
	Detect     DetectConfig     `yaml:"detect"`
	Archive    ArchiveConfig    `yaml:"archive"`
	Alert      AlertConfig      `yaml:"alert"`
}

// ServerConfig holds the HTTP listener + global log level.
type ServerConfig struct {
	Port     int    `yaml:"port"`
	LogLevel string `yaml:"log_level"`
}

// CollectorsConfig owns the cadence and capacity of every input
// source. Intervals are durations (e.g. 30s, 5m); rate limits are
// integers in tokens/sec. Zero values are forbidden for the
// poll-interval knobs (validation lives in Validate()).
type CollectorsConfig struct {
	SyslogAddr         string        `yaml:"syslog_addr"`
	SnmpPollInterval   time.Duration `yaml:"snmp_poll_interval"`
	HissqlPollInterval time.Duration `yaml:"hissql_poll_interval"`
	WebhookRateLimit   int           `yaml:"webhook_rate_limit"`
}

// DetectConfig is the rule-engine block. The defaults (z=3.0, 30%
// drop) are conservative — tightening them fires more alerts, which
// an operator would only want once the on-call rotation is staffed
// to absorb the noise.
type DetectConfig struct {
	ZScoreThreshold       float64       `yaml:"zscore_threshold"`
	InterfaceJitterWindow time.Duration `yaml:"interface_jitter_window"`
	ChannelOfflineWindow  time.Duration `yaml:"channel_offline_window"`
	RateDropThresholdPct  float64       `yaml:"rate_drop_threshold_pct"`
}

// ArchiveConfig owns the cold migrator (journald-style month files
// under data/archive/).
type ArchiveConfig struct {
	RetentionDays int    `yaml:"retention_days"`
	MigrateTime   string `yaml:"migrate_time"`
}

// AlertConfig controls the outbound Feishu retry / token-bucket
// behavior. RetryDelays uses Go's duration codec; a 3-step backoff
// [1m, 5m, 30m] is a reasonable default for a 1-attempt / 5m /
// 30m / 1h SLA without writing code.
type AlertConfig struct {
	FeishuRateLimit  int             `yaml:"feishu_rate_limit"`
	FeishuRetryMax   int             `yaml:"feishu_retry_max"`
	FeishuRetryDelays []time.Duration `yaml:"feishu_retry_delays"`
}

// DefaultConfigPath is the path Load() consults when HISOPS_CONFIG_PATH
// is unset. Relative paths are resolved against the binary's CWD —
// the wrapped `hisops` binary runs from the project root, so a
// vanilla `go run ./cmd/hisops` finds config/hisops.yaml automatically.
const DefaultConfigPath = "config/hisops.yaml"

// defaultYAML returns a fully populated YAMLFile. It is the
// single source of truth for non-credential defaults; both LoadYAML
// (file present but partial) and the missing-file branch use these
// values, so a brand-new install can boot without ever touching
// the YAML.
func defaultYAML() YAMLFile {
	return YAMLFile{
		Server: ServerConfig{
			Port:     19999,
			LogLevel: "info",
		},
		Collectors: CollectorsConfig{
			SyslogAddr:         ":1514",
			SnmpPollInterval:   30 * time.Second,
			HissqlPollInterval: 5 * time.Second,
			WebhookRateLimit:   10,
		},
		Detect: DetectConfig{
			ZScoreThreshold:       3.0,
			InterfaceJitterWindow: 5 * time.Minute,
			ChannelOfflineWindow:  5 * time.Minute,
			RateDropThresholdPct:  30.0,
		},
		Archive: ArchiveConfig{
			RetentionDays: 365,
			MigrateTime:   "03:00",
		},
		Alert: AlertConfig{
			FeishuRateLimit:   10,
			FeishuRetryMax:    3,
			FeishuRetryDelays: []time.Duration{1 * time.Minute, 5 * time.Minute, 30 * time.Minute},
		},
	}
}

// LoadYAML reads the YAML config from `path`. If `path` is empty
// it falls back to DefaultConfigPath. A missing file is NOT a hard
// error — the operator may want to run with env-only config (the
// historical T1..T16 path) and we should not force a YAML onto
// every existing deployment. The returned YAMLFile is always fully
// populated (defaults fill any missing field).
//
// The function is intentionally a tiny wrapper around yaml.Unmarshal
// so the unit test in tests/config_loader_test.go can exercise the
// full chain — defaults → merge → parsed values.
func LoadYAML(path string) (YAMLFile, error) {
	if path == "" {
		path = DefaultConfigPath
	}
	yf := defaultYAML()
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return yf, nil
		}
		return yf, fmt.Errorf("read config %s: %w", path, err)
	}
	if err := yaml.Unmarshal(data, &yf); err != nil {
		return yf, fmt.Errorf("parse config %s: %w", path, err)
	}
	return yf, nil
}

// Validate returns nil if the YAML is sane enough to boot. The
// checks are deliberately narrow — we only fail on values that
// would crash a downstream goroutine or never fire the rule
// engine at all. Aesthetic preferences (log_level, port) are
// NOT here; they get filtered by the consumer.
func (y *YAMLFile) Validate() error {
	if y.Server.Port < 1 || y.Server.Port > 65535 {
		return fmt.Errorf("server.port %d out of range", y.Server.Port)
	}
	if y.Collectors.SnmpPollInterval <= 0 {
		return errors.New("collectors.snmp_poll_interval must be > 0")
	}
	if y.Collectors.HissqlPollInterval <= 0 {
		return errors.New("collectors.hissql_poll_interval must be > 0")
	}
	if y.Collectors.WebhookRateLimit <= 0 {
		return errors.New("collectors.webhook_rate_limit must be > 0")
	}
	if y.Detect.ZScoreThreshold <= 0 {
		return errors.New("detect.zscore_threshold must be > 0")
	}
	if y.Detect.RateDropThresholdPct <= 0 || y.Detect.RateDropThresholdPct > 100 {
		return errors.New("detect.rate_drop_threshold_pct must be in (0, 100]")
	}
	if y.Archive.RetentionDays < 30 {
		return errors.New("archive.retention_days must be >= 30 (matches floor in main)")
	}
	if y.Alert.FeishuRetryMax < 1 {
		return errors.New("alert.feishu_retry_max must be >= 1")
	}
	return nil
}
