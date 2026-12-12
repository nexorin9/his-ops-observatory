// Package tests — weekly_test.go: unit coverage for the T26
// weekly-draft aggregator.
//
// 覆盖点:
//
//   - ComputeWindow: 给定任意时间戳,返回 7-day + prev 7-day
//     slice 与 ISO 周次标签。
//   - Aggregate: 喂入固定 events/alerts/tickets/incidents,
//     断言 3 张表 / 关键事件 / 日级 mini-bar / 环比。
//   - Render: 给定一份 Summary,断言 Markdown 含三张表 +
//     关键事件 + 趋势说明 + 7 日 mini-bar。
//   - Bootstrap: 第一次启动生成文件,第二次启动 no-op。
//   - Audit: weekly-generated 走 audit 闭包词表 (kind 字面量
//     必须等于 "weekly-generated")。
//
// 模式与 score_health_test 一致: 纯函数走纯数据,涉及文件
// I/O 的 Bootstrap 走 t.TempDir(); 不依赖 sqlite 替身。
package tests

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"his-ops-observatory/internal/audit"
	"his-ops-observatory/internal/correlation"
	"his-ops-observatory/internal/detect"
	"his-ops-observatory/internal/store"
	"his-ops-observatory/internal/ticket"
	"his-ops-observatory/internal/weekly"
)

// fixedMon2026W19 is Monday 2026-05-04 09:00:00 UTC. From
// there we can derive a known 7-day window. (Verified
// empirically: time.UnixMilli(1777885200000).UTC() = Monday
// 2026-05-04 09:00:00 UTC, ISO week 19.)
const fixedMon2026W18Ms int64 = 1777885200000

// mkWeeklyEvent is a builder that keeps test data short. Count
// defaults to 1 so callers do not have to spell it out.
func mkWeeklyEvent(biz, src string, tsMs int64, count int64) store.Event {
	return store.Event{
		Source:   src,
		BizType:  biz,
		Count:    count,
		TsMs:     tsMs,
		MachineID: "host-a",
	}
}

func mkWeeklyAlert(axis, subj, sev string, tsMs int64) detect.Alert {
	return detect.Alert{
		Axis:       axis,
		Subject:    subj,
		Severity:   sev,
		Message:    "test alert " + sev,
		DetectedAt: time.UnixMilli(tsMs).UTC(),
		IdemKey:    axis + "/" + subj + "/" + itoaForTest(tsMs),
	}
}

func mkWeeklyTicket(state, axis, subj string, tsMs int64) ticket.Ticket {
	return ticket.Ticket{
		ID:          "T-" + state + "-" + subj,
		Title:       "ticket for " + subj,
		Axis:        axis,
		Subject:     subj,
		Severity:    "warn",
		Priority:    ticket.PriorityP2,
		State:       ticket.State(state),
		Source:      "detect",
		UpdatedAtMs: tsMs,
		CreatedAtMs: tsMs,
	}
}

func mkWeeklyIncident(system, tag, sev, biz string, tsMs int64,
	alerts ...string) correlation.Incident {
	return correlation.Incident{
		Signature:  "sig-" + system + "-" + tag,
		Tag:        tag,
		Severity:   sev,
		System:     system,
		BizType:    biz,
		AlertIdems: alerts,
		DetectedAt: time.UnixMilli(tsMs).UTC(),
	}
}

func itoaForTest(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// TestComputeWindow_MondayAnchor confirms that for a known
// Monday 09:00 UTC, the window is exactly 7 days and the
// previous window is 7 days earlier.
func TestComputeWindow_MondayAnchor(t *testing.T) {
	win, err := weekly.ComputeWindow(fixedMon2026W18Ms)
	if err != nil {
		t.Fatalf("ComputeWindow: %v", err)
	}
	if got := win.ToMs - win.FromMs; got != 7*24*60*60*1000 {
		t.Fatalf("window length = %d, want 7d", got)
	}
	if got := win.FromMs - win.PrevToMs; got != 0 {
		// current window starts at the previous window's end.
		t.Fatalf("prev window end != current start: %d", got)
	}
	if got := win.PrevFromMs - (win.FromMs - 7*24*60*60*1000); got != 0 {
		t.Fatalf("prev window start = %d, want current-7d", got)
	}
	if !strings.HasPrefix(win.Label, "2026-W") {
		t.Fatalf("label = %q, want 2026-W... prefix", win.Label)
	}
}

// TestComputeWindow_MidWeek confirms that for a Wednesday the
// window end is still anchored to Monday 09:00 UTC, not "now".
func TestComputeWindow_MidWeek(t *testing.T) {
	// 2026-05-06 (Wed) 14:30 UTC.
	wedMs := fixedMon2026W18Ms + 2*24*60*60*1000 + 5*60*60*1000 + 30*60*1000
	win, err := weekly.ComputeWindow(wedMs)
	if err != nil {
		t.Fatalf("ComputeWindow: %v", err)
	}
	// Should be the same as the Monday-anchor window.
	monWin, _ := weekly.ComputeWindow(fixedMon2026W18Ms)
	if win.FromMs != monWin.FromMs || win.ToMs != monWin.ToMs {
		t.Fatalf("midweek window = %+v, want = %+v", win, monWin)
	}
}

func TestAggregate_BuildsThreeTablesAndDeltas(t *testing.T) {
	nowMs := fixedMon2026W18Ms + 3*24*60*60*1000 // Thursday
	dayMs := int64(24 * 60 * 60 * 1000)
	win, _ := weekly.ComputeWindow(nowMs)
	in := weekly.Input{
		Win: win,
		// Current week: 100 register, 60 pay, 10 admit.
		Events: []store.Event{
			mkWeeklyEvent("register", "his-sql", nowMs-1*dayMs, 100),
			mkWeeklyEvent("pay", "his-sql", nowMs-2*dayMs, 60),
			mkWeeklyEvent("admit", "his-sql", nowMs-3*dayMs, 10),
		},
		// Previous week: 50 register, 100 pay (pay dropped 40%).
		PrevEvents: []store.Event{
			mkWeeklyEvent("register", "his-sql", nowMs-8*dayMs, 50),
			mkWeeklyEvent("pay", "his-sql", nowMs-9*dayMs, 100),
		},
		Alerts: []detect.Alert{
			mkWeeklyAlert("rate", "register", "crit", nowMs-dayMs),
			mkWeeklyAlert("rate", "register", "warn", nowMs-2*dayMs),
			mkWeeklyAlert("interface", "his-register", "warn", nowMs-dayMs),
		},
		Incidents: []correlation.Incident{
			mkWeeklyIncident("his-register", "cascade", "crit",
				"register", nowMs-dayMs, "a1", "a2", "a3"),
		},
		PrevIncidents: []correlation.Incident{
			mkWeeklyIncident("his-register", "cascade", "warn",
				"register", nowMs-8*dayMs, "b1"),
		},
		Tickets: []ticket.Ticket{
			mkWeeklyTicket("new", "interface", "his-register", nowMs-dayMs),
			mkWeeklyTicket("triaged", "interface", "his-register", nowMs-2*dayMs),
			mkWeeklyTicket("dispatched", "channel", "lis-printer", nowMs-3*dayMs),
		},
		PrevTickets: []ticket.Ticket{
			mkWeeklyTicket("closed", "interface", "his-register", nowMs-8*dayMs),
		},
	}
	s := weekly.Aggregate(in)

	// Totals.
	if s.TotalEvents != 170 {
		t.Fatalf("TotalEvents = %d, want 170", s.TotalEvents)
	}
	if s.TotalAlerts != 3 {
		t.Fatalf("TotalAlerts = %d, want 3", s.TotalAlerts)
	}
	if s.TotalTickets != 3 {
		t.Fatalf("TotalTickets = %d, want 3", s.TotalTickets)
	}
	if s.TotalIncidents != 1 {
		t.Fatalf("TotalIncidents = %d, want 1", s.TotalIncidents)
	}
	// WoW totals.
	if s.PrevTotalEvents != 150 {
		t.Fatalf("PrevTotalEvents = %d, want 150", s.PrevTotalEvents)
	}
	if s.PrevTotalIncidents != 1 {
		t.Fatalf("PrevTotalIncidents = %d, want 1", s.PrevTotalIncidents)
	}

	// Biz table: 3 rows sorted by event count desc.
	if len(s.Biz) != 3 {
		t.Fatalf("Biz rows = %d, want 3", len(s.Biz))
	}
	if s.Biz[0].BizType != "register" || s.Biz[0].EventCount != 100 {
		t.Fatalf("Biz[0] = %+v, want register/100", s.Biz[0])
	}
	// register: prev=50, count=100 → +50 (+100%)
	if s.Biz[0].PrevCount != 50 || s.Biz[0].CountDelta != 50 {
		t.Fatalf("register WoW = %+v, want prev=50 delta=+50",
			s.Biz[0])
	}
	// pay: prev=100, count=60 → -40 (-40%)
	var payRow *weekly.BizRow
	for i := range s.Biz {
		if s.Biz[i].BizType == "pay" {
			payRow = &s.Biz[i]
		}
	}
	if payRow == nil {
		t.Fatal("pay row missing")
	}
	if payRow.PrevCount != 100 || payRow.CountDelta != -40 {
		t.Fatalf("pay WoW = %+v, want prev=100 delta=-40", payRow)
	}
	if payRow.CountDeltaPct >= 0 ||
		payRow.CountDeltaPct < -40.01 ||
		payRow.CountDeltaPct > -39.99 {
		t.Fatalf("pay pct = %.2f, want -40.00", payRow.CountDeltaPct)
	}
	// Biz[register] should have alertCount > 0 from rate-axis.
	if s.Biz[0].AlertCount < 2 {
		// 2 rate-axis alerts on register subject
		t.Fatalf("register alerts = %d, want >= 2", s.Biz[0].AlertCount)
	}
	if s.Biz[0].IncidentCount != 1 {
		t.Fatalf("register incidents = %d, want 1", s.Biz[0].IncidentCount)
	}

	// Sys table: his-register has 1 incident + 2 tickets; lis-printer has 1 ticket.
	if len(s.Sys) != 2 {
		t.Fatalf("Sys rows = %d, want 2", len(s.Sys))
	}
	if s.Sys[0].System != "his-register" {
		t.Fatalf("Sys[0].System = %q, want his-register", s.Sys[0].System)
	}
	if s.Sys[0].IncidentCount != 1 || s.Sys[0].TicketCount != 2 {
		t.Fatalf("his-register sys row = %+v, want inc=1 tkt=2", s.Sys[0])
	}
	if s.Sys[0].IncidentDelta != 0 {
		// 1 current - 1 prev = 0
		t.Fatalf("his-register delta = %d, want 0", s.Sys[0].IncidentDelta)
	}

	// State table: 5 fixed rows in lifecycle order.
	if len(s.State) != 5 {
		t.Fatalf("State rows = %d, want 5", len(s.State))
	}
	wantOrder := []string{"new", "triaged", "dispatched", "resolved", "closed"}
	for i, r := range s.State {
		if r.State != wantOrder[i] {
			t.Fatalf("State[%d] = %q, want %q", i, r.State, wantOrder[i])
		}
	}
	if s.State[0].Count != 1 || s.State[1].Count != 1 || s.State[2].Count != 1 {
		t.Fatalf("state counts = %+v, want 1/1/1 in new/triaged/dispatched",
			s.State)
	}
	if s.State[4].Count != 0 || s.State[4].PrevCount != 1 {
		t.Fatalf("closed row = %+v, want 0/1", s.State[4])
	}

	// Key events: at least the 1 incident.
	if len(s.Keys) < 1 {
		t.Fatal("Keys empty, want >= 1")
	}
	if s.Keys[0].Kind != "incident" {
		t.Fatalf("Keys[0].Kind = %q, want incident", s.Keys[0].Kind)
	}

	// Daily: 7 buckets, in chronological order.
	if len(s.Daily) != 7 {
		t.Fatalf("Daily buckets = %d, want 7", len(s.Daily))
	}
	if s.Daily[0].Day !=
		time.UnixMilli(win.FromMs).UTC().Format("2006-01-02") {
		t.Fatalf("Daily[0].Day = %q, want %q",
			s.Daily[0].Day,
			time.UnixMilli(win.FromMs).UTC().Format("2006-01-02"))
	}
	// 1 alert on the day 2 (Wednesday = nowMs - 1*dayMs lands on
	// Daily[1]; the alert in this fixture is at nowMs-dayMs which
	// is one day back from Thursday, i.e. Wednesday = Daily[2]).
	if s.Daily[2].Alerts < 1 {
		t.Fatalf("Daily[2] alerts = %d, want >= 1", s.Daily[2].Alerts)
	}
}

func TestRender_ContainsThreeTablesKeyEventsAndBar(t *testing.T) {
	nowMs := fixedMon2026W18Ms + 3*24*60*60*1000
	win, _ := weekly.ComputeWindow(nowMs)
	s := weekly.Aggregate(weekly.Input{
		Win:     win,
		Events:  []store.Event{mkWeeklyEvent("register", "his-sql", nowMs-1*int64(24*60*60*1000), 50)},
		Alerts:  []detect.Alert{mkWeeklyAlert("rate", "register", "crit", nowMs-int64(24*60*60*1000))},
		Tickets: []ticket.Ticket{mkWeeklyTicket("new", "interface", "his-register", nowMs-int64(24*60*60*1000))},
	})
	s.GeneratedMs = nowMs
	md := weekly.Render(s)
	for _, want := range []string{
		"# HIS 业务运行周报 —",
		"## 本周概览",
		"## 业务域 (biz_type) 维度",
		"## 责任方 (system) 维度",
		"## 工单状态分布",
		"## 关键事件",
		"## 趋势说明",
		"## 7 日事件量分布",
		"| register |",                       // biz row
		"| his-register |",                  // sys row
		"| 待分诊 (new) |",                  // state row
		"█",                                  // bar
		"事件量较上周",                       // trend text
	} {
		if !strings.Contains(md, want) {
			t.Errorf("rendered Markdown missing %q", want)
		}
	}
}

func TestRender_EmptyDataHandled(t *testing.T) {
	nowMs := fixedMon2026W18Ms
	win, _ := weekly.ComputeWindow(nowMs)
	s := weekly.Aggregate(weekly.Input{Win: win})
	s.GeneratedMs = nowMs
	md := weekly.Render(s)
	// Empty data should still render: 5 fixed state rows, basic
	// trend line, and the "无日级事件" string. We do NOT expect
	// "_本周无工单数据_" because buildStateRows always emits 5
	// fixed rows (one per state, all 0) so the 状态 表 never
	// takes the empty branch.
	for _, want := range []string{
		"## 工单状态分布",
		"| 已关闭 (closed) |",
		"## 趋势说明",
		"基本平稳",
		"_本周 7 日无任何事件。_",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("empty-data render missing %q", want)
		}
	}
}

// stubSource is a fixed-Input DataSource for testing the cron
// loop without spinning up real stores.
type stubSource struct {
	in   weekly.Input
	err  error
	calls int
}

func (s *stubSource) LoadWeeklyInput(_ context.Context, _ int64) (weekly.Input, error) {
	s.calls++
	return s.in, s.err
}

func TestRunner_BootstrapGeneratesAndIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	src := &stubSource{in: weekly.Input{
		Win:     mustWin(t, fixedMon2026W18Ms),
		Events:  []store.Event{mkWeeklyEvent("register", "his-sql", fixedMon2026W18Ms, 5)},
	}}
	r := weekly.NewRunner(src, dir, nil)
	r.Now = func() time.Time { return time.UnixMilli(fixedMon2026W18Ms).UTC() }
	// First call: file does not exist → generate.
	out, err := r.Bootstrap(context.Background())
	if err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	if _, err := os.Stat(out); err != nil {
		t.Fatalf("weekly file not created: %v", err)
	}
	if !strings.HasSuffix(out, ".md") {
		t.Fatalf("path %q does not end in .md", out)
	}
	if src.calls != 1 {
		t.Fatalf("LoadWeeklyInput calls = %d, want 1", src.calls)
	}
	// Second call: file exists → no work.
	out2, err := r.Bootstrap(context.Background())
	if err != nil {
		t.Fatalf("Bootstrap second: %v", err)
	}
	if out2 != out {
		t.Fatalf("second Bootstrap returned %q, want same as first %q", out2, out)
	}
	if src.calls != 1 {
		t.Fatalf("LoadWeeklyInput calls after idempotent run = %d, want 1", src.calls)
	}
}

func TestRunner_GenerateAt_EmitsAudit(t *testing.T) {
	dir := t.TempDir()
	src := &stubSource{in: weekly.Input{
		Win:    mustWin(t, fixedMon2026W18Ms),
		Events: []store.Event{mkWeeklyEvent("register", "his-sql", fixedMon2026W18Ms, 1)},
	}}
	auditPath := filepath.Join(dir, "audit.log")
	aw, err := audit.New(dir)
	if err != nil {
		t.Fatalf("audit.New: %v", err)
	}
	defer aw.Close()
	if aw.FilePath() != auditPath {
		t.Fatalf("audit file = %q, want %q", aw.FilePath(), auditPath)
	}
	r := weekly.NewRunner(src, dir, aw)
	r.Now = func() time.Time { return time.UnixMilli(fixedMon2026W18Ms).UTC() }
	out, err := r.GenerateAt(context.Background(), fixedMon2026W18Ms)
	if err != nil {
		t.Fatalf("GenerateAt: %v", err)
	}
	if _, err := os.Stat(out); err != nil {
		t.Fatalf("weekly file missing: %v", err)
	}
	// The audit log should now contain exactly one line.
	contents, err := os.ReadFile(auditPath)
	if err != nil {
		t.Fatalf("read audit: %v", err)
	}
	if len(contents) == 0 {
		t.Fatal("audit log empty")
	}
	if !strings.Contains(string(contents), `"kind":"weekly-generated"`) {
		t.Fatalf("audit line missing weekly-generated: %s", contents)
	}
	// Confirm the closed vocabulary constant.
	if audit.KindWeeklyGenerated != "weekly-generated" {
		t.Fatalf("KindWeeklyGenerated = %q, want weekly-generated",
			audit.KindWeeklyGenerated)
	}
}

// mustWin is a tiny test helper that fails the test on
// ComputeWindow error so the call site stays a single line.
func mustWin(t *testing.T, ms int64) weekly.Window {
	t.Helper()
	w, err := weekly.ComputeWindow(ms)
	if err != nil {
		t.Fatalf("ComputeWindow: %v", err)
	}
	return w
}

func TestWeeklyPath_IsDeterministic(t *testing.T) {
	p1 := weekly.WeeklyPath("/tmp/data", "2026-W18")
	p2 := weekly.WeeklyPath("/tmp/data", "2026-W18")
	if p1 != p2 {
		t.Fatalf("path non-deterministic: %q vs %q", p1, p2)
	}
	if !strings.HasSuffix(p1, filepath.Join("weekly", "2026-W18.md")) {
		t.Fatalf("path = %q, want suffix /weekly/2026-W18.md", p1)
	}
}
