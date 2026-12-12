package middleware

import (
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"gopkg.in/yaml.v3"
)

// FileConfig is the on-disk shape. It is identical to Config but
// tagged with yaml so the operator file is self-documenting:
//
//   ratelimit:
//     enabled: true
//     global: { rps: 100, burst: 200 }
//     rules:
//       - prefix: /api/audit
//         rps: 5
//         burst: 10
//       - prefix: /api/
//         rps: 50
//         burst: 100
//       - prefix: /webhook/
//         rps: 10
//         burst: 20
//
// We accept both "rules: [ {prefix, rps, burst} ]" (flat) and the
// nested "limit: { rps, burst }" form via the inline tag in PathRule.
type FileConfig struct {
	RateLimit Config `yaml:"ratelimit"`
}

// FileLoader watches a YAML file and atomically swaps the in-memory
// Manager when the file changes. The watch is a simple mtime poll
// (no fsnotify dep) running on a caller-supplied tick — the spec
// only requires "hot reload", not "sub-second".
type FileLoader struct {
	path string
	mgr  *Manager
	tick time.Duration
	stop chan struct{}

	lastMtime atomic.Int64 // unix nanos; 0 = uninitialised
}

// NewFileLoader creates a loader for path. The Manager is built
// from Default() if the file is missing or unreadable; a subsequent
// successful Reload() replaces it.
func NewFileLoader(path string, mgr *Manager) *FileLoader {
	return &FileLoader{
		path: path,
		mgr:  mgr,
		tick: 2 * time.Second,
		stop: make(chan struct{}),
	}
}

// Reload reads the file and, on success, swaps the Manager's config.
// On parse error the existing config is preserved (the operator
// already broke the running limit; failing the reload is worse than
// ignoring a typo).
func (l *FileLoader) Reload() error {
	info, err := os.Stat(l.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil // missing file == no override
		}
		return fmt.Errorf("stat %s: %w", l.path, err)
	}
	raw, err := os.ReadFile(l.path)
	if err != nil {
		return fmt.Errorf("read %s: %w", l.path, err)
	}
	var fc FileConfig
	if err := yaml.Unmarshal(raw, &fc); err != nil {
		return fmt.Errorf("parse %s: %w", l.path, err)
	}
	l.mgr.mu.Lock()
	l.mgr.cfg = fc.RateLimit
	if l.mgr.cfg.Global.RPS <= 0 && l.mgr.cfg.Global.Burst <= 0 && !l.mgr.cfg.Enabled {
		// All zero + disabled → keep the current defaults rather
		// than lock the door open on a partially-typed file.
		l.mgr.cfg = Default()
	}
	l.mgr.recompileLocked()
	l.mgr.mu.Unlock()
	l.lastMtime.Store(info.ModTime().UnixNano())
	return nil
}

// Run starts the polling loop. It returns when Stop() is called or
// the supplied ctx-like channel is closed. The first tick fires
// immediately so a freshly written file is picked up without a 2s
// wait.
func (l *FileLoader) Run(done <-chan struct{}) {
	t := time.NewTicker(l.tick)
	defer t.Stop()
	// Initial load — best effort; missing file is fine.
	_ = l.Reload()
	for {
		select {
		case <-done:
			return
		case <-l.stop:
			return
		case <-t.C:
			info, err := os.Stat(l.path)
			if err != nil {
				continue
			}
			if info.ModTime().UnixNano() != l.lastMtime.Load() {
				_ = l.Reload()
			}
		}
	}
}

// Stop signals the polling loop to exit. Safe to call once.
func (l *FileLoader) Stop() {
	select {
	case <-l.stop:
		// already closed
	default:
		close(l.stop)
	}
}
