// Package weekly — cron.go: T26 定时任务 + 启动兜底。
//
// 触发策略:
//
//   1. 启动时,若 data/weekly/ 当前周文件不存在,立即生成一份
//      兜底周报 (Bootstrap) — 这样新部署 / 升级 / 重启后,
//      第一次有人打开 /api/weekly-draft 不会看到空目录。
//
//   2. Run 启动后,每分钟检查一次;若当前时间已到达
//      「本周一 09:00」 调度点 且 本进程尚未为该调度点生成
//      过 (lastFireMs < 调度点),则触发一次周报生成。
//
//   3. /api/weekly-draft 端点 复用 Generate(Load(...)) 走同
//      一份代码 — 不存在「定时」 与 「手动」 两套路径。
//
// 时间取 UTC (避免多机房跨时区导致周一 09:00 漂移);周次按
// ISO 8601 — 一年第一周是包含该年第一个周四的那一周, 与
// 院内 OA / Outlook 周次一致。
package weekly

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"his-ops-observatory/internal/audit"
	"his-ops-observatory/internal/correlation"
	"his-ops-observatory/internal/detect"
	"his-ops-observatory/internal/store"
	"his-ops-observatory/internal/ticket"
)

// DataSource is the 4-store accessor the cron and /api handler
// use to load 7-day slices. It is an interface so the cron can
// be exercised in tests with a stub that returns fixed data.
type DataSource interface {
	LoadWeeklyInput(ctx context.Context, nowMs int64) (Input, error)
}

// LiveDataSource is the production implementation. It reads
// from the events store, the ticket store, the detect alert
// JSONL file, and the correlation incident engine. All four
// reads are independent and concurrent-safe.
type LiveDataSource struct {
	Events   *store.Store
	Tickets  *ticket.Store
	Engine   *correlation.Engine
	DetectDir string // dataDir for detect.LoadAlerts
}

// LoadWeeklyInput fans out the 4 reads and assembles a Window
// for nowMs. Each read is bounded by WindowMs (7 days) for
// current, and the same 7-day slice one week earlier for
// Prev* fields. The reads happen sequentially — they touch
// different files and would not meaningfully overlap; the
// dominant latency is the ticket query, which is indexed.
func (l *LiveDataSource) LoadWeeklyInput(ctx context.Context, nowMs int64) (Input, error) {
	win, err := ComputeWindow(nowMs)
	if err != nil {
		return Input{}, err
	}
	ev, err := l.Events.QueryFiltered(ctx, store.EventFilter{
		FromMs: win.FromMs,
		ToMs:   win.ToMs,
		Limit:  5000,
	})
	if err != nil {
		return Input{}, fmt.Errorf("weekly: events: %w", err)
	}
	prevEv, err := l.Events.QueryFiltered(ctx, store.EventFilter{
		FromMs: win.PrevFromMs,
		ToMs:   win.PrevToMs,
		Limit:  5000,
	})
	if err != nil {
		return Input{}, fmt.Errorf("weekly: prev events: %w", err)
	}
	// Alerts: use the JSONL tail-reader; it walks newest-first
	// and we ask for a generous limit (1000) so even a busy
	// week fits.
	alerts, err := detect.LoadAlerts(l.DetectDir, detect.AlertFilter{
		From:  time.UnixMilli(win.FromMs).UTC(),
		To:    time.UnixMilli(win.ToMs).UTC(),
		Limit: 1000,
	})
	if err != nil {
		return Input{}, fmt.Errorf("weekly: alerts: %w", err)
	}
	prevAlerts, err := detect.LoadAlerts(l.DetectDir, detect.AlertFilter{
		From:  time.UnixMilli(win.PrevFromMs).UTC(),
		To:    time.UnixMilli(win.PrevToMs).UTC(),
		Limit: 1000,
	})
	if err != nil {
		return Input{}, fmt.Errorf("weekly: prev alerts: %w", err)
	}
	// Tickets: filter on updated_at_ms to catch state changes
	// happening this week (not just creation). Limit 1000 caps
	// memory and matches the alerts limit. The store is
	// best-effort in main.go (a failure to open leaves the
	// pool disabled), so we tolerate a nil Tickets here.
	var ts, prevTs []ticket.Ticket
	if l.Tickets != nil {
		ts, err = l.Tickets.QueryFiltered(ctx, ticket.TicketFilter{
			FromMs: win.FromMs,
			ToMs:   win.ToMs,
			Limit:  1000,
		})
		if err != nil {
			return Input{}, fmt.Errorf("weekly: tickets: %w", err)
		}
		prevTs, err = l.Tickets.QueryFiltered(ctx, ticket.TicketFilter{
			FromMs: win.PrevFromMs,
			ToMs:   win.PrevToMs,
			Limit:  1000,
		})
		if err != nil {
			return Input{}, fmt.Errorf("weekly: prev tickets: %w", err)
		}
	}
	// Incidents: time-bounded read. We pass 1000 as the upper
	// bound; the engine's own IncidentsRange clamps to its
	// limit. The correlation engine is also best-effort.
	var incs, prevIncs []correlation.Incident
	if l.Engine != nil {
		incs, err = l.Engine.IncidentsRange(ctx, win.FromMs, win.ToMs, 1000)
		if err != nil {
			return Input{}, fmt.Errorf("weekly: incidents: %w", err)
		}
		prevIncs, err = l.Engine.IncidentsRange(ctx, win.PrevFromMs, win.PrevToMs, 1000)
		if err != nil {
			return Input{}, fmt.Errorf("weekly: prev incidents: %w", err)
		}
	}
	return Input{
		Win:            win,
		Events:         ev,
		Alerts:         alerts,
		Tickets:        ts,
		Incidents:      incs,
		PrevEvents:     prevEv,
		PrevAlerts:     prevAlerts,
		PrevTickets:    prevTs,
		PrevIncidents:  prevIncs,
	}, nil
}

// ComputeWindow returns the 7-day slice ending at the most
// recent Monday 09:00 UTC relative to nowMs. The label is
// "YYYY-Www" (ISO week).
//
// Rationale: by aligning the window end to Monday 09:00, the
// cron is fire-on-the-dot and the WoW comparison is exact 7
// days earlier. The window covers [Mon 09:00, next Mon 09:00).
func ComputeWindow(nowMs int64) (Window, error) {
	if nowMs <= 0 {
		return Window{}, errors.New("weekly: nowMs must be positive")
	}
	now := time.UnixMilli(nowMs).UTC()
	// Find the most recent Monday 09:00 UTC at or before now.
	// weekday: Sunday=0 .. Saturday=6 in Go.
	daysBack := int(now.Weekday()) // 0 if Sunday
	if now.Weekday() == time.Sunday {
		daysBack = 7
	}
	// We want Monday, so if today is Monday we keep 0; if
	// Tuesday, 1; ... ; if Sunday, we go back 6 (NOT 7,
	// because 7 lands on the previous week's Sunday, which
	// is 1 day past the boundary we want).
	if now.Weekday() == time.Sunday {
		daysBack = 6
	} else {
		// Mon=1, Tue=2, ... Sat=6
		daysBack = int(now.Weekday()) - 1
	}
	monday := time.Date(now.Year(), now.Month(), now.Day(), 9, 0, 0, 0, time.UTC).
		AddDate(0, 0, -daysBack)
	to := monday.Add(7 * 24 * time.Hour)
	from := monday
	prevTo := from
	prevFrom := from.AddDate(0, 0, -7)
	year, week := from.ISOWeek()
	return Window{
		FromMs:     from.UnixMilli(),
		ToMs:       to.UnixMilli(),
		PrevFromMs: prevFrom.UnixMilli(),
		PrevToMs:   prevTo.UnixMilli(),
		Label:      fmt.Sprintf("%d-W%02d", year, week),
	}, nil
}

// Runner is the long-lived cron loop. Construct via NewRunner
// and call Run(ctx). It is safe to call Bootstrap before
// Run — the bootstrap is independent of the loop state.
type Runner struct {
	Source     DataSource
	DataDir    string // data dir for data/weekly/ outputs
	Audit      *audit.Writer
	Tick       time.Duration // default 1m
	Now        func() time.Time

	mu        sync.Mutex
	lastFireMs int64 // unix-ms of the last successful fire (or 0)
}

// NewRunner wires the four required dependencies and applies
// defaults. audit may be nil — in that case we skip emitting
// the audit line (used by tests that don't need it).
func NewRunner(src DataSource, dataDir string, aw *audit.Writer) *Runner {
	return &Runner{
		Source:  src,
		DataDir: dataDir,
		Audit:   aw,
		Tick:    1 * time.Minute,
		Now:     time.Now,
	}
}

// Bootstrap is the first-start generation. If the current
// week's file does not exist, it generates one immediately.
// Idempotent — safe to call from main on every startup; the
// cost is one filesystem stat per process boot.
func (r *Runner) Bootstrap(ctx context.Context) (string, error) {
	if r.Now == nil {
		r.Now = time.Now
	}
	nowMs := r.Now().UnixMilli()
	win, err := ComputeWindow(nowMs)
	if err != nil {
		return "", err
	}
	out := WeeklyPath(r.DataDir, win.Label)
	if _, err := os.Stat(out); err == nil {
		// Already exists — no bootstrap needed.
		return out, nil
	} else if !os.IsNotExist(err) {
		return "", fmt.Errorf("weekly: stat %s: %w", out, err)
	}
	return r.GenerateAt(ctx, nowMs)
}

// Run is the long-lived ticker. It returns when ctx is
// cancelled. The loop checks once per Tick (default 1m)
// whether the scheduled Monday 09:00 UTC time has passed
// without a successful fire; if so, GenerateAt is called.
func (r *Runner) Run(ctx context.Context) {
	if r.Tick <= 0 {
		r.Tick = 1 * time.Minute
	}
	if r.Now == nil {
		r.Now = time.Now
	}
	t := time.NewTicker(r.Tick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			r.maybeFire(ctx)
		}
	}
}

// maybeFire is the once-a-tick decision. It computes the
// "scheduled Monday 09:00 UTC at or before now" anchor and
// fires GenerateAt if lastFireMs is still behind that
// anchor. After a successful fire it stores the anchor as
// lastFireMs so the next tick is a no-op until the schedule
// moves forward.
func (r *Runner) maybeFire(ctx context.Context) {
	now := r.Now().UTC()
	// Find this week's scheduled Monday 09:00 UTC.
	daysBack := 0
	switch now.Weekday() {
	case time.Sunday:
		daysBack = 6
	case time.Monday:
		daysBack = 0
	default:
		daysBack = int(now.Weekday()) - 1
	}
	scheduled := time.Date(now.Year(), now.Month(), now.Day(), 9, 0, 0, 0, time.UTC).
		AddDate(0, 0, -daysBack)
	if now.Before(scheduled) {
		// Monday 09:00 hasn't happened yet this week.
		return
	}
	r.mu.Lock()
	last := r.lastFireMs
	r.mu.Unlock()
	if last >= scheduled.UnixMilli() {
		return
	}
	if _, err := r.GenerateAt(ctx, now.UnixMilli()); err != nil {
		// Don't bump lastFireMs on error — the next tick will
		// retry. Audit log gets a single line for the failure
		// path? No: this is a non-state-changing scheduler
		// error, log to stderr and move on.
		fmt.Fprintf(os.Stderr, "weekly: cron fire failed: %v\n", err)
		return
	}
	r.mu.Lock()
	r.lastFireMs = scheduled.UnixMilli()
	r.mu.Unlock()
}

// GenerateAt is the one-shot generator used by both the cron
// loop and the /api/weekly-draft handler. It always writes to
// data/weekly/<Label>.md and emits a weekly-generated audit
// line (when r.Audit is non-nil).
func (r *Runner) GenerateAt(ctx context.Context, nowMs int64) (string, error) {
	if r.Source == nil {
		return "", errors.New("weekly: Runner.Source is nil")
	}
	in, err := r.Source.LoadWeeklyInput(ctx, nowMs)
	if err != nil {
		return "", fmt.Errorf("weekly: load input: %w", err)
	}
	summary := Aggregate(in)
	summary.GeneratedMs = nowMs
	md := Render(summary)
	out := WeeklyPath(r.DataDir, summary.Window.Label)
	if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		return "", fmt.Errorf("weekly: mkdir %s: %w", filepath.Dir(out), err)
	}
	if err := os.WriteFile(out, []byte(md), 0o644); err != nil {
		return "", fmt.Errorf("weekly: write %s: %w", out, err)
	}
	if r.Audit != nil {
		_ = r.Audit.Write(audit.Entry{
			Kind:     audit.KindWeeklyGenerated,
			Actor:    "weekly-cron",
			Action:   "generate",
			TicketID: summary.Window.Label,
			From:     "",
			To:       out,
			Reason: fmt.Sprintf("events=%d alerts=%d tickets=%d incidents=%d",
				summary.TotalEvents, summary.TotalAlerts,
				summary.TotalTickets, summary.TotalIncidents),
		})
	}
	return out, nil
}

// WeeklyPath returns data/weekly/<label>.md under dataDir.
func WeeklyPath(dataDir, label string) string {
	return filepath.Join(dataDir, "weekly", label+".md")
}

// ListWeekly returns all generated weekly files, newest first.
// Used by the dashboard to list "周报历史". The function
// tolerates a missing directory (returns empty slice) so
// callers can use it before Bootstrap.
func ListWeekly(dataDir string) ([]string, error) {
	dir := filepath.Join(dataDir, "weekly")
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("weekly: readdir %s: %w", dir, err)
	}
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if !strings.HasSuffix(e.Name(), ".md") {
			continue
		}
		out = append(out, filepath.Join(dir, e.Name()))
	}
	sort.Sort(sort.Reverse(sort.StringSlice(out)))
	return out, nil
}
