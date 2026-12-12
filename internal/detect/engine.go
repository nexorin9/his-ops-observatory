// Package detect — engine.go: the Detect stage of the 9-stage pipeline.
//
// The engine runs as a background goroutine on a fixed interval
// (default 30s). On each tick it pulls the last cfg.WindowMs of
// events from the store, runs the three rule evaluators, and:
//   - Writes the new alerts to data/detect_alerts.jsonl (dedup-by-idem).
//   - Emits alerts on an in-memory channel for downstream consumers
//     (the alert / Feishu webhook layer, the SSE stream) without
//     blocking the main loop.
//
// Engine never panics on a malformed event or a missing baseline;
// every failure path is logged and the next tick starts fresh.
package detect

import (
	"context"
	"log"
	"sync"
	"time"

	"his-ops-observatory/internal/store"
)

// Sink is the contract downstream consumers implement. The Feishu
// webhook task (T10) will provide one; the SSE stream (T14) will
// provide another; tests provide a recording one. Implementations
// MUST NOT block — wrap with a goroutine if the work is slow.
type Sink interface {
	OnAlert(a Alert)
}

// Engine is the running Detect stage. It is goroutine-safe; Close()
// shuts it down cleanly.
type Engine struct {
	st       *store.Store
	cfg      RuleConfig
	dataDir  string
	interval time.Duration
	mu       sync.RWMutex
	// lastAlerts holds the most recent scan's alerts so the recovery
	// evaluator can compare the current scan against the previous
	// one. Cleared on each tick.
	lastAlerts []Alert
	sinks      []Sink
	stopCh     chan struct{}
	doneCh     chan struct{}
	logger     *log.Logger
}

// EngineConfig is the bootstrap-side configuration for the engine.
// Field names match the keys the YAML config layer (T17) will write.
type EngineConfig struct {
	DataDir  string
	Interval time.Duration
	Rules    RuleConfig
	Logger   *log.Logger
}

// NewEngine builds a Detect engine. Interval <= 0 falls back to 30s.
// The engine is not started; call Run() in a goroutine.
func NewEngine(st *store.Store, ec EngineConfig) *Engine {
	if st == nil {
		panic("detect: nil store")
	}
	if ec.Interval <= 0 {
		ec.Interval = 30 * time.Second
	}
	if ec.Rules.WindowMs == 0 {
		ec.Rules = DefaultRuleConfig()
	}
	if ec.Logger == nil {
		ec.Logger = log.Default()
	}
	return &Engine{
		st:       st,
		cfg:      ec.Rules,
		dataDir:  ec.DataDir,
		interval: ec.Interval,
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
		logger:   ec.Logger,
	}
}

// AttachSink registers a downstream consumer. Sinks receive alerts
// fired by a tick; the same alert is broadcast to every attached
// sink. Order is preserved: sinks are called in registration order.
func (e *Engine) AttachSink(s Sink) {
	if s == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.sinks = append(e.sinks, s)
}

// LastAlerts returns a snapshot of the most recent tick's alerts.
// Read-only — callers must not mutate the returned slice.
func (e *Engine) LastAlerts() []Alert {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]Alert, len(e.lastAlerts))
	copy(out, e.lastAlerts)
	return out
}

// Run is the main loop. It blocks until Close() is called or ctx
// is cancelled. The first tick runs immediately; subsequent ticks
// wait for `interval`. Errors on a single tick are logged and the
// loop continues.
func (e *Engine) Run(ctx context.Context) {
	defer close(e.doneCh)
	timer := time.NewTimer(0) // fire immediately on first iteration
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.stopCh:
			return
		case <-timer.C:
			if err := e.Tick(ctx); err != nil {
				e.logger.Printf("detect: tick error: %v", err)
			}
			timer.Reset(e.interval)
		}
	}
}

// Close stops the engine and waits for the Run loop to exit. Safe
// to call multiple times.
func (e *Engine) Close() {
	select {
	case <-e.stopCh:
		// already closed
	default:
		close(e.stopCh)
	}
	<-e.doneCh
}

// Tick runs one evaluation cycle. Exposed for tests so the harness
// can drive the engine deterministically without waiting for the
// real timer. Returns nil on success; the per-evaluator errors are
// logged but do not fail the tick (a missing baseline must not
// stop the interface / channel axes).
func (e *Engine) Tick(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	// Pull the last WindowMs of events from the store. We bound the
	// count at 5000 so a runaway collector cannot OOM the engine.
	lookback := int64(e.cfg.WindowMs)
	events, err := e.st.Recent(ctx, 5000)
	if err != nil {
		return err
	}
	// Filter to the window — the store query is "newest N" so the
	// oldest events are trimmed, but the window upper bound (now)
	// still needs to be applied.
	now := e.cfg.Now
	if now.IsZero() {
		now = time.Now()
	}
	cutoff := now.UnixMilli() - lookback
	filtered := make([]store.Event, 0, len(events))
	for _, ev := range events {
		if ev.TsMs >= cutoff {
			filtered = append(filtered, ev)
		}
	}

	// 1. Load baselines for the rate axis. A missing file is non-fatal.
	baselines, _ := LoadBaselinesFromDir(e.dataDir)
	bucketSec := 300
	for _, bl := range baselines {
		if bl.BucketSec > 0 {
			bucketSec = bl.BucketSec
		}
	}

	// 2. Run the three evaluators.
	ifaceAlerts := EvaluateInterface(filtered, e.cfg)
	chanAlerts := EvaluateChannel(filtered, e.cfg)
	rateAlerts := EvaluateRate(filtered, baselines, bucketSec, e.cfg)
	priorAlerts := e.LastAlerts()
	recoveries := EvaluateRecovery(filtered, priorAlerts, e.cfg)

	all := make([]Alert, 0, len(ifaceAlerts)+len(chanAlerts)+len(rateAlerts)+len(recoveries))
	all = append(all, ifaceAlerts...)
	all = append(all, chanAlerts...)
	all = append(all, rateAlerts...)
	all = append(all, recoveries...)

	// 3. Persist + broadcast. We persist only the firing alerts
	// (severity != "info") so the on-disk JSONL is a clean audit
	// trail of pages. Recoveries are broadcast only.
	for _, a := range all {
		if a.Severity == "info" {
			e.broadcast(a)
			continue
		}
		if err := PersistAlert(e.dataDir, a, 2048); err != nil {
			e.logger.Printf("detect: persist: %v", err)
		}
		e.broadcast(a)
	}

	// 4. Cache the alerts (non-recovery) for the next tick's
	// recovery evaluator.
	cache := make([]Alert, 0, len(ifaceAlerts)+len(chanAlerts)+len(rateAlerts))
	cache = append(cache, ifaceAlerts...)
	cache = append(cache, chanAlerts...)
	cache = append(cache, rateAlerts...)
	e.mu.Lock()
	e.lastAlerts = cache
	e.mu.Unlock()
	return nil
}

// broadcast sends a to every registered sink. Each sink call is
// wrapped so a slow / panicking sink cannot break the others; the
// test harness relies on this.
func (e *Engine) broadcast(a Alert) {
	e.mu.RLock()
	sinks := make([]Sink, len(e.sinks))
	copy(sinks, e.sinks)
	e.mu.RUnlock()
	for _, s := range sinks {
		func(s Sink) {
			defer func() {
				if r := recover(); r != nil {
					e.logger.Printf("detect: sink panic: %v", r)
				}
			}()
			s.OnAlert(a)
		}(s)
	}
}
