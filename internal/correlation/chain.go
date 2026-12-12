// Package correlation — chain.go: cross-source event chain attribution.
//
// Background
// ----------
// The 9-stage pipeline (Collect→Store→Learn→Detect→Check→Stream→
// Archive→Query→Score) emits per-axis alerts independently: a single
// detect tick can produce an interface warn, a channel crit, and a
// rate warn at roughly the same wall-clock. To a 值守员 this looks
// like three separate "pages" to triage when the underlying cause is
// the same incident — e.g. an HIS 接口超时 cascade that also takes a
// 收费窗口 printer offline and stalls 挂号 flow rate.
//
// The correlation engine collapses these into one incident. It
// implements detect.Sink so the engine's broadcast loop hands every
// alert to it; the engine maintains a 5-minute sliding window of the
// last 256 alerts and runs a rule chain on each tick. When the rule
// fires it produces one Incident row + an attribution tag and queues a
// single Feishu card with severity=crit.
//
// The correlation engine is intentionally additive: it never modifies
// the underlying detect.Alert rows, never talks back to the store
// directly, and never re-fires the same incident inside a 5-minute
// cooldown (so a sustained outage does not page once per tick).
//
// Persistence: data/incidents.db (sibling to alert_queue.db /
// tickets.db). One row per correlated incident; the JSON column
// stores the underlying alert idem_keys for replay / drill-down.
package correlation

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"his-ops-observatory/internal/detect"

	_ "modernc.org/sqlite"
)

// Default knobs. The values are conservative; an operator can tune
// via EngineConfig without recompiling.
const (
	DefaultWindowMs    = 5 * 60 * 1000 // 5 min sliding window
	DefaultCooldownMs  = 5 * 60 * 1000 // same incident won't re-fire inside this
	DefaultMaxBuffered = 256           // cap on retained alerts
)

// EngineConfig is the bootstrap-side configuration. All fields are
// optional (zero values fall back to Default*).
type EngineConfig struct {
	DBPath            string        // path to incidents.db; empty = in-memory
	WindowMs          int64         // sliding window length
	CooldownMs        int64         // dedup window per incident signature
	MaxBuffered       int           // max alerts retained in memory
	Now               func() time.Time // clock injection (tests)
	Logger            *log.Logger
	OnIncident        func(Incident) // optional in-process callback
}

// Engine holds the correlation state. It is goroutine-safe; the
// detect engine broadcasts OnAlert from a single goroutine, but the
// caller may also call Tick() from another goroutine.
type Engine struct {
	cfg      EngineConfig
	db       *sql.DB
	logger   *log.Logger
	mu       sync.Mutex
	buffer   []alertStamp
	lastFire map[string]int64 // signature -> last fire unix-ms
	now      func() time.Time
	stopCh   chan struct{}
	doneCh   chan struct{}
	started  bool
}

// alertStamp is one buffered alert, kept for the sliding window.
type alertStamp struct {
	Alert detect.Alert
	Taken time.Time
}

// Incident is the row written to data/incidents.db. The Signature
// field is the dedup key for the cooldown check; a duplicate
// signature inside CooldownMs is dropped.
type Incident struct {
	ID          int64     `json:"id"`
	Signature   string    `json:"signature"`
	Tag         string    `json:"tag"`
	Severity    string    `json:"severity"`
	System      string    `json:"system"`      // inferred interface subject
	Channel     string    `json:"channel"`     // inferred channel subject
	BizType     string    `json:"biz_type"`    // inferred rate subject
	AlertIdems  []string  `json:"alert_idems"` // contributing alerts
	DetectedAt  time.Time `json:"detected_at"`
}

// NewEngine constructs a correlation engine. dbPath == "" uses an
// in-memory SQLite (suitable for tests). The returned engine is not
// running; call Run() in a goroutine to start the periodic tick.
func NewEngine(cfg EngineConfig) (*Engine, error) {
	if cfg.WindowMs <= 0 {
		cfg.WindowMs = DefaultWindowMs
	}
	if cfg.CooldownMs <= 0 {
		cfg.CooldownMs = DefaultCooldownMs
	}
	if cfg.MaxBuffered <= 0 {
		cfg.MaxBuffered = DefaultMaxBuffered
	}
	if cfg.Logger == nil {
		cfg.Logger = log.Default()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	e := &Engine{
		cfg:      cfg,
		logger:   cfg.Logger,
		buffer:   make([]alertStamp, 0, cfg.MaxBuffered),
		lastFire: make(map[string]int64),
		now:      cfg.Now,
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
		started:  false,
	}
	if cfg.DBPath != "" {
		db, err := openIncidentsDB(cfg.DBPath)
		if err != nil {
			return nil, fmt.Errorf("correlation: open db: %w", err)
		}
		e.db = db
	}
	return e, nil
}

// OnAlert implements detect.Sink. The detect engine calls this on
// every alert it fires. We retain a copy in the sliding window and
// run the rule chain eagerly — that way a fast burst of events
// correlates without waiting for the periodic tick.
func (e *Engine) OnAlert(a detect.Alert) {
	if a.Axis == "" {
		return
	}
	e.mu.Lock()
	e.buffer = append(e.buffer, alertStamp{Alert: a, Taken: e.now()})
	if len(e.buffer) > e.cfg.MaxBuffered {
		// Drop oldest. We accept the lossy tail: a sustained spike
		// of >256 alerts/5min is already an outage on its own and
		// the rate axis is captured by the most recent 256.
		drop := len(e.buffer) - e.cfg.MaxBuffered
		e.buffer = e.buffer[drop:]
	}
	e.mu.Unlock()
	// Eager correlation: same logic as Tick, run on every alert so
	// the cascade correlation is not gated by the 5s ticker.
	e.evaluate(e.now())
}

// Tick is exposed for tests and the periodic loop. It trims the
// sliding window to WindowMs and runs the rule chain. Tick itself
// does NOT fire incidents — it only trims. Incidents fire from
// OnAlert or evaluate(). This separation keeps the test harness
// deterministic.
func (e *Engine) Tick(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	cutoff := e.now().Add(-time.Duration(e.cfg.WindowMs) * time.Millisecond)
	e.mu.Lock()
	trimmed := e.buffer[:0]
	for _, s := range e.buffer {
		if s.Taken.After(cutoff) {
			trimmed = append(trimmed, s)
		}
	}
	e.buffer = trimmed
	e.mu.Unlock()
	return nil
}

// Run is the periodic loop. It calls Tick on a 5s cadence and
// returns when Close() is called or ctx is cancelled.
func (e *Engine) Run(ctx context.Context) {
	e.mu.Lock()
	if e.started {
		e.mu.Unlock()
		return
	}
	e.started = true
	e.mu.Unlock()
	defer close(e.doneCh)
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.stopCh:
			return
		case <-t.C:
			if err := e.Tick(ctx); err != nil {
				e.logger.Printf("correlation: tick: %v", err)
			}
		}
	}
}

// Close stops the engine and closes the SQLite handle. If Run() was
// never started, Close() skips the goroutine join so the call is
// safe to use from tests that drive the engine via OnAlert + Evaluate
// alone.
func (e *Engine) Close() error {
	e.mu.Lock()
	started := e.started
	e.mu.Unlock()
	if started {
		select {
		case <-e.stopCh:
		default:
			close(e.stopCh)
		}
		<-e.doneCh
	}
	if e.db != nil {
		return e.db.Close()
	}
	return nil
}

// evaluate runs the rule chain. It is called from OnAlert (eager)
// and is exported as Evaluate for tests. Caller must NOT hold the
// engine mutex; this method takes it itself.
func (e *Engine) evaluate(now time.Time) {
	if now.IsZero() {
		now = e.now()
	}
	cutoff := now.Add(-time.Duration(e.cfg.WindowMs) * time.Millisecond)

	e.mu.Lock()
	window := make([]detect.Alert, 0, len(e.buffer))
	for _, s := range e.buffer {
		if s.Taken.After(cutoff) {
			window = append(window, s.Alert)
		}
	}
	// Cooldown check: build the proposed signature, then drop
	// if the same signature was already fired inside CooldownMs.
	proposed := buildChainMatch(window, now)
	if proposed == nil {
		e.mu.Unlock()
		return
	}
	if last, ok := e.lastFire[proposed.Signature]; ok {
		if now.UnixMilli()-last < e.cfg.CooldownMs {
			e.mu.Unlock()
			return
		}
	}
	e.lastFire[proposed.Signature] = now.UnixMilli()
	e.mu.Unlock()

	// Convert the rule-chain proposal into a persistable Incident.
	// We do this AFTER releasing the lock because the persist path
	// may take SQLite I/O and we don't want to hold the engine
	// mutex across it.
	inc := Incident{
		Signature:  proposed.Signature,
		Tag:        proposed.Tag,
		Severity:   proposed.Severity,
		System:     proposed.System,
		Channel:    proposed.Channel,
		BizType:    proposed.BizType,
		AlertIdems: proposed.Idems,
		DetectedAt: now,
	}

	// Persist (best-effort) + invoke callback. The callback is what
	// main.go wires to the Feishu alert queue.
	if e.db != nil {
		if err := e.persist(inc); err != nil {
			e.logger.Printf("correlation: persist: %v", err)
		} else {
			// Re-read the row so the callback / persistence consumer
			// sees the same ID the SQLite file has. We pull by
			// signature+ms; if a parallel writer beat us, we'll get
			// back the earlier id — fine, the signatures are
			// already deduped by the cooldown gate above.
			if last, err := e.lookupIncident(inc.Signature, now.UnixMilli()); err == nil {
				inc.ID = last
			}
		}
	}
	if e.cfg.OnIncident != nil {
		e.cfg.OnIncident(inc)
	}
}

// Evaluate is the public, lock-free form of evaluate(). It is the
// entry point tests use to drive the engine deterministically.
func (e *Engine) Evaluate(now time.Time) {
	e.evaluate(now)
}

// chainMatch is the result of buildChainMatch. Signature is the
// stable identity of the proposed incident; Tag is the attribution
// label; System/Channel/BizType populate the per-axis subject hints
// for the human-readable card.
type chainMatch struct {
	Signature string
	Tag       string
	Severity  string
	System    string
	Channel   string
	BizType   string
	Idems     []string
}

// buildChainMatch scans the window for the rule chain. It returns
// nil when the chain does not match. The signature includes the
// three subject hints so two parallel outages on different surfaces
// are NOT collapsed into one incident.
//
// Rule chain (matches task #24 spec):
//
//	interface_timeouts >= 3  AND
//	channel_offline   >= 1   AND
//	rate_drop         >= 30%
//
// where rate_drop is read from detect.Alert.Value: the rate
// evaluator in detect/rules.go already records the percent drop in
// Value (negative or positive), so we treat the absolute deviation as
// the magnitude.
func buildChainMatch(window []detect.Alert, now time.Time) *chainMatch {
	var ifaceCount, chanCount int
	var ifaceSubjects []string
	var chanSubject string
	var rateSubject string
	var rateDrop float64
	var ifaceIdems, chanIdems, rateIdems []string
	idems := make([]string, 0, 8)

	for _, a := range window {
		switch a.Axis {
		case detect.AxisInterface:
			if a.Severity == "info" {
				continue
			}
			if a.Metric == "latency_ms" || a.Metric == "status" {
				ifaceCount++
				ifaceSubjects = append(ifaceSubjects, a.Subject)
				ifaceIdems = append(ifaceIdems, a.IdemKey)
				idems = append(idems, a.IdemKey)
			}
		case detect.AxisChannel:
			if a.Severity == "info" {
				continue
			}
			if a.Metric == "status" && a.Value == 0 {
				chanCount++
				if chanSubject == "" {
					chanSubject = a.Subject
				}
				chanIdems = append(chanIdems, a.IdemKey)
				idems = append(idems, a.IdemKey)
			}
		case detect.AxisRate:
			if a.Severity == "info" {
				continue
			}
			if a.Metric == "count" {
				// The rate axis stores a deviation in Value; we
				// accept a drop in either direction so a sign flip
				// in the rule layer doesn't silently suppress
				// correlation. We track the largest absolute drop
				// inside the window.
				abs := a.Value
				if abs < 0 {
					abs = -abs
				}
				if abs > rateDrop {
					rateDrop = abs
					rateSubject = a.Subject
				}
				rateIdems = append(rateIdems, a.IdemKey)
				idems = append(idems, a.IdemKey)
			}
		}
	}

	// Rule chain gate.
	if ifaceCount < 3 || chanCount < 1 || rateDrop < 30.0 {
		return nil
	}

	systemHint := pickPrimary(ifaceSubjects)
	tag := RenderAttribution(systemHint, chanSubject)
	sig := signature(systemHint, chanSubject, rateSubject)

	return &chainMatch{
		Signature: sig,
		Tag:       tag,
		Severity:  "crit",
		System:    systemHint,
		Channel:   chanSubject,
		BizType:   rateSubject,
		Idems:     idems,
	}
}

// pickPrimary returns the most-frequent non-empty subject; ties
// break to the first occurrence. Returns "" when no subjects.
func pickPrimary(subjects []string) string {
	if len(subjects) == 0 {
		return ""
	}
	counts := make(map[string]int, len(subjects))
	order := make([]string, 0, len(subjects))
	for _, s := range subjects {
		if s == "" {
			continue
		}
		if _, ok := counts[s]; !ok {
			order = append(order, s)
		}
		counts[s]++
	}
	best := ""
	bestN := 0
	for _, s := range order {
		if counts[s] > bestN {
			best = s
			bestN = counts[s]
		}
	}
	return best
}

// signature builds the dedup key. Subjects are lowercased + trimmed
// so a single HIS instance with multiple but-identical subject
// labels does not double-fire.
func signature(system, channel, bizType string) string {
	return "inc-" + norm(system) + "|" + norm(channel) + "|" + norm(bizType)
}

func norm(s string) string {
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c = c + ('a' - 'A')
		}
		if c != ' ' && c != '\t' {
			out = append(out, c)
		}
	}
	if len(out) == 0 {
		return "-"
	}
	return string(out)
}

// persist writes an incident to data/incidents.db. idems are stored
// as a JSON array. We do not transact the insert — the table is
// append-only and a single-writer SQLite is fine without one.
func (e *Engine) persist(inc Incident) error {
	if e.db == nil {
		return errors.New("correlation: db not open")
	}
	idemsJSON, err := json.Marshal(inc.AlertIdems)
	if err != nil {
		return fmt.Errorf("marshal idems: %w", err)
	}
	now := inc.DetectedAt
	if now.IsZero() {
		now = time.Now()
	}
	_, err = e.db.Exec(
		`INSERT INTO incidents(signature, tag, severity, system, channel, biz_type, alert_idems_json, detected_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		inc.Signature, inc.Tag, inc.Severity, inc.System, inc.Channel, inc.BizType, string(idemsJSON), now.UnixMilli(),
	)
	if err != nil {
		return fmt.Errorf("insert incident: %w", err)
	}
	return nil
}

// lookupIncident returns the SQLite row id for a signature inserted
// at exactly detectedAtMs. Used after persist() to attach the
// assigned primary key to the in-memory Incident handed to the
// OnIncident callback. The query is bounded by (signature, ms) so
// a parallel writer's same-signature row is at most returned in
// place of ours — both IDs are valid for the same incident.
func (e *Engine) lookupIncident(signature string, detectedAtMs int64) (int64, error) {
	if e.db == nil {
		return 0, errors.New("correlation: db not open")
	}
	var id int64
	err := e.db.QueryRow(
		`SELECT id FROM incidents WHERE signature = ? AND detected_at_ms = ? ORDER BY id DESC LIMIT 1`,
		signature, detectedAtMs,
	).Scan(&id)
	if err != nil {
		return 0, err
	}
	return id, nil
}

// openIncidentsDB opens (or creates) the incidents SQLite file with
// the schema applied. The DSN matches the store package's WAL mode
// for consistency.
func openIncidentsDB(path string) (*sql.DB, error) {
	dsn := fmt.Sprintf("file:%s?_journal_mode=WAL&_busy_timeout=5000&_synchronous=NORMAL&_foreign_keys=on", path)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(1)
	if _, err := db.Exec(`
CREATE TABLE IF NOT EXISTS incidents (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    signature       TEXT    NOT NULL,
    tag             TEXT    NOT NULL,
    severity        TEXT    NOT NULL,
    system          TEXT    NOT NULL DEFAULT '',
    channel         TEXT    NOT NULL DEFAULT '',
    biz_type        TEXT    NOT NULL DEFAULT '',
    alert_idems_json TEXT   NOT NULL DEFAULT '[]',
    detected_at_ms  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_incidents_sig_time ON incidents(signature, detected_at_ms);
`); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("correlation: ddl: %w", err)
	}
	return db, nil
}

// RecentIncidents returns the most recent N incidents. Used by the
// /api/incidents handler (T25 will expose this); here it gives tests
// a way to read back what was persisted.
func (e *Engine) RecentIncidents(ctx context.Context, limit int) ([]Incident, error) {
	if e.db == nil {
		return nil, nil
	}
	rows, err := e.db.QueryContext(ctx,
		`SELECT id, signature, tag, severity, system, channel, biz_type, alert_idems_json, detected_at_ms
         FROM incidents ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Incident, 0, limit)
	for rows.Next() {
		var inc Incident
		var idemsJSON string
		var detectedMs int64
		if err := rows.Scan(&inc.ID, &inc.Signature, &inc.Tag, &inc.Severity, &inc.System, &inc.Channel, &inc.BizType, &idemsJSON, &detectedMs); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(idemsJSON), &inc.AlertIdems)
		inc.DetectedAt = time.UnixMilli(detectedMs).UTC()
		out = append(out, inc)
	}
	return out, rows.Err()
}

// IncidentsRange is the T25 /api/incidents back-end. The time bounds
// are inclusive against detected_at_ms. limit caps the row count
// (T25 hard cap = 500). When both bounds are zero the function
// degenerates to RecentIncidents for backwards compatibility.
func (e *Engine) IncidentsRange(ctx context.Context, fromMs, toMs int64, limit int) ([]Incident, error) {
	if e.db == nil {
		return nil, nil
	}
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	var (
		clauses []string
		args    []any
	)
	if fromMs > 0 {
		clauses = append(clauses, "detected_at_ms >= ?")
		args = append(args, fromMs)
	}
	if toMs > 0 {
		clauses = append(clauses, "detected_at_ms <= ?")
		args = append(args, toMs)
	}
	where := ""
	if len(clauses) > 0 {
		where = "WHERE " + strings.Join(clauses, " AND ")
	}
	q := fmt.Sprintf(`
SELECT id, signature, tag, severity, system, channel, biz_type, alert_idems_json, detected_at_ms
FROM incidents %s
ORDER BY id DESC LIMIT ?
`, where)
	args = append(args, limit)
	rows, err := e.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("correlation: range: %w", err)
	}
	defer rows.Close()
	out := make([]Incident, 0, limit)
	for rows.Next() {
		var inc Incident
		var idemsJSON string
		var detectedMs int64
		if err := rows.Scan(&inc.ID, &inc.Signature, &inc.Tag, &inc.Severity, &inc.System, &inc.Channel, &inc.BizType, &idemsJSON, &detectedMs); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(idemsJSON), &inc.AlertIdems)
		inc.DetectedAt = time.UnixMilli(detectedMs).UTC()
		out = append(out, inc)
	}
	return out, rows.Err()
}
