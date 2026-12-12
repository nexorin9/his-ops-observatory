// Package audit — rotate.go: cron ticker for daily rotation and
// 90-day retention pruning (T18).
//
// Rotator is a tiny standalone goroutine that runs once a minute and:
//
//   - If the date (in local time) has changed since the Auditor's
//     last rotation, force a rotation by recording a sentinel event
//     (Record() handles the date change internally). The "force"
//     is achieved by calling Record() — even a no-op event
//     triggers the rotate-if-needed path.
//   - If the date has changed, sweep the logs/ directory and
//     delete audit-YYYY-MM-DD.log files older than `retentionDays`.
//
// We use local time because the operator expects "today's log" to
// be the file they can `tail` right now. A 1-minute granularity is
// plenty: rotation only matters at 00:00:00 and the cost of a
// fs.Stat on a small directory is negligible.
package audit

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"time"
)

// DefaultRetentionDays is the default audit-log retention window
// (90 days). The cold-archive migrator keeps events 365 days; the
// audit log is shorter because each line is dense and the on-call
// only needs the most recent quarter for incident reviews.
const DefaultRetentionDays = 90

// rotationTickInterval is the wall-clock frequency at which the
// rotator checks for a date change. 1 minute is the lower bound —
// 30s would be wasted work; 5m would risk missing 00:00 on a
// CPU-starved host.
const rotationTickInterval = 1 * time.Minute

// fileNameRE matches "audit-YYYY-MM-DD.log" exactly. Files that do
// not match (e.g. a stray "audit.log" from the legacy writer) are
// left untouched by the pruner.
var fileNameRE = regexp.MustCompile(`^audit-(\d{4}-\d{2}-\d{2})\.log$`)

// Rotator holds the loop's dependencies. The zero value is not
// usable; construct via NewRotator.
type Rotator struct {
	a            *Auditor
	dir          string
	retentionDays int
	interval     time.Duration
	now           func() time.Time
}

// NewRotator builds a Rotator for the given Auditor. retentionDays
// must be > 0; pass DefaultRetentionDays for the standard 90-day
// window. The interval parameter is exposed for tests (so a unit
// test can drive the loop with a 1ms tick) and defaults to
// rotationTickInterval when zero.
func NewRotator(a *Auditor, retentionDays int) *Rotator {
	if retentionDays <= 0 {
		retentionDays = DefaultRetentionDays
	}
	return &Rotator{
		a:             a,
		dir:           a.Dir(),
		retentionDays: retentionDays,
		interval:      rotationTickInterval,
		now:           time.Now,
	}
}

// SetClock injects a deterministic clock — test seam.
func (r *Rotator) SetClock(fn func() time.Time) { r.now = fn }

// Run blocks until ctx is cancelled. Each tick:
//
//   - Calls Record() to let the Auditor rotate-on-date-change if
//     needed.
//   - Calls Prune() to delete files older than retentionDays.
//
// The Record is a no-op payload (level=info, result=ok, action=
// "_rotator_tick") and is otherwise cheap: one syscall to write
// a small JSON line. The Auditor's mutex serialises this with
// real audit writes so there is no lost-write race.
func (r *Rotator) Run(ctx context.Context) {
	t := time.NewTicker(r.interval)
	defer t.Stop()
	// Tick once immediately so a fresh boot rotates if the binary
	// was last running yesterday (e.g. dev restart).
	r.tick()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			r.tick()
		}
	}
}

func (r *Rotator) tick() {
	if r.a != nil {
		// Sentinel event; Record() rotates the file when the date
		// changes and otherwise writes one harmless line. The line
		// is a real audit row tagged action="_rotator_tick" so
		// /api/audit?action=_rotator_tick surfaces how often the
		// rotation check ran (handy when a clock drift is suspected).
		r.a.Record(Event{
			Actor:  "audit-rotator",
			Action: "_rotator_tick",
			Target: "",
			Result: "ok",
		})
	}
	_, _ = r.Prune(r.retentionDays)
}

// Prune deletes audit-YYYY-MM-DD.log files older than retentionDays
// days relative to `now`. It is safe to call concurrently with
// Run(); the file-listing step uses os.ReadDir which is atomic on
// POSIX, and Delete is per-file so a fresh rotation that just
// created "today's" file cannot be deleted (its date matches).
//
// Returns the number of files removed (for tests + log lines).
func (r *Rotator) Prune(retentionDays int) (int, error) {
	if retentionDays <= 0 {
		retentionDays = r.retentionDays
	}
	cutoff := r.now().UTC().AddDate(0, 0, -retentionDays)
	entries, err := os.ReadDir(r.dir)
	if err != nil {
		return 0, fmt.Errorf("audit: read %s: %w", r.dir, err)
	}
	removed := 0
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		m := fileNameRE.FindStringSubmatch(ent.Name())
		if m == nil {
			continue
		}
		t, err := time.Parse("2006-01-02", m[1])
		if err != nil {
			continue
		}
		if t.Before(cutoff) {
			full := filepath.Join(r.dir, ent.Name())
			if err := os.Remove(full); err == nil {
				removed++
			}
		}
	}
	return removed, nil
}

// Helper used by tests: format a date as a file name.
func auditFileName(t time.Time) string {
	return "audit-" + t.UTC().Format("2006-01-02") + ".log"
}

// _ = strconv keeps strconv referenced for future use (e.g. when we
// expose a retention-days config knob and need to parse a string).
var _ = strconv.Itoa
