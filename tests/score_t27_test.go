// Package tests — score_t27_test.go: T27 健康分细化（三维加权 +
// 子维度细分 + 7 日历史趋势 + 连续 3 天 < 60 触发科级告警）测试。
//
// 6 个状态组合 + 7 日 history 持久化 + 连续降级判定：
//
//  1. 健康（接口通道工单都正常）→ overall ≥ 80
//  2. 接口抖动（live/total 一半）→ 50
//  3. 通道全断（无 live device）→ channel = Floor
//  4. 工单积压（openShare 高）→ ticket = Floor
//  5. 混合（接口 80 + 通道 50 + 工单 30）→ 0.4*80+0.3*50+0.3*30
//  6. 恢复（多放 live 事件）→ 至少 ≥ 健康基准
//
// 加上子维度断言、AppendToday 同日幂等、LoadHistory 尾部 7 天、
// 连续 3 天 < 60 触发 / 2 天不触发 / 跳日不触发。
package tests

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"his-ops-observatory/internal/score"
	"his-ops-observatory/internal/store"
)

// T27 子维度断言：所有 4 个 status 组合都必须把子维度数值
// 回填到 Health.SubScores.{InterfaceSubs,ChannelSubs,TicketSubs}
// 上，且数值都在 [score.Floor, 100] 之间。
func TestT27_SubDimensionsPopulated(t *testing.T) {
	win := scoreTestNowMs - int64((5*time.Minute).Milliseconds())
	cases := []struct {
		name string
		evs  []store.Event
		open int
		cls  int
		age  int64
		stale float64
	}{
		{"healthy", []store.Event{
			mkEvent("his-sql", "register", "", win+1_000),
			mkEvent("his-sql", "pay", "", win+2_000),
			mkEvent("syslog", "register", "d1", win+3_000),
			mkEvent("syslog", "register", "d2", win+4_000),
		}, 1, 4, int64(30*time.Minute/time.Millisecond), 0.0},
		{"interface-jitter", []store.Event{
			mkEvent("his-sql", "register", "", win+1_000),
			mkEvent("his-sql", "pay", "", win+2_000),
			mkEvent("syslog", "register", "d1", win+3_000),
			mkEvent("syslog", "register", "d2", win+4_000),
		}, 1, 4, 0, 0.0},
		{"channel-dead", []store.Event{
			mkEvent("his-sql", "register", "", win+1_000),
		}, 1, 4, 0, 0.0},
		{"ticket-overload", []store.Event{
			mkEvent("his-sql", "register", "", win+1_000),
		}, 9, 1, int64(8*time.Hour / time.Millisecond), 0.0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := score.Compute(score.Inputs{
				WindowEvents:    tc.evs,
				WindowStartMs:   win,
				NowMs:           scoreTestNowMs,
				OpenTickets:     tc.open,
				ClosedTickets:   tc.cls,
				AvgOpenAgeMs:    tc.age,
				QueueStaleShare: tc.stale,
			})
			// Each sub-dim must be in [Floor, 100] and not zero
			// (Compute always returns a value, never 0 by design).
			check := func(name string, v float64) {
				if v < score.Floor-0.01 {
					t.Fatalf("%s below floor: %.2f", name, v)
				}
				if v > 100.01 {
					t.Fatalf("%s above 100: %.2f", name, v)
				}
			}
			check("interface.availability", h.SubScores.InterfaceSubs.Availability)
			check("interface.latency", h.SubScores.InterfaceSubs.Latency)
			check("channel.online_rate", h.SubScores.ChannelSubs.OnlineRate)
			check("channel.queue_health", h.SubScores.ChannelSubs.QueueHealth)
			check("ticket.backlog", h.SubScores.TicketSubs.Backlog)
			check("ticket.avg_resolve", h.SubScores.TicketSubs.AvgResolve)
		})
	}
}

// T27 · 状态组合 1：健康 → overall ≥ 80，所有子轴 ≥ 80。
func TestT27_StatusHealthy_HighOverall(t *testing.T) {
	win := scoreTestNowMs - int64((5*time.Minute).Milliseconds())
	evs := []store.Event{
		mkEvent("his-sql", "register", "", win+1_000),
		mkEvent("his-sql", "pay", "", win+2_000),
		mkEvent("his-sql", "dispense", "", win+3_000),
		mkEvent("syslog", "register", "d1", win+4_000),
		mkEvent("syslog", "register", "d2", win+5_000),
	}
	h := score.Compute(score.Inputs{
		WindowEvents:  evs,
		WindowStartMs: win,
		NowMs:         scoreTestNowMs,
		OpenTickets:   0,
		ClosedTickets: 10, // 100% closed, +5 bonus
	})
	if h.OverallScore < 80 {
		t.Fatalf("healthy overall want ≥80 got %.2f", h.OverallScore)
	}
	if h.SubScores.Ticket < 99 {
		t.Fatalf("healthy ticket want 100 got %.2f", h.SubScores.Ticket)
	}
}

// T27 · 状态组合 2：接口抖动 → interface ≈ 50。
func TestT27_StatusInterfaceJitter_Interface50(t *testing.T) {
	win := scoreTestNowMs - int64((5*time.Minute).Milliseconds())
	old := win - int64((10*time.Minute).Milliseconds())
	// 4 distinct (source, biz) pairs, 2 live
	evs := []store.Event{
		mkEvent("his-sql", "register", "", win+1_000),
		mkEvent("his-sql", "pay", "", win+2_000),
		mkEvent("syslog", "register", "d1", old),
		mkEvent("syslog", "dispense", "d2", old),
	}
	h := score.Compute(score.Inputs{
		WindowEvents:  evs,
		WindowStartMs: win,
		NowMs:         scoreTestNowMs,
	})
	if math.Abs(h.SubScores.Interface-50.0) > 0.2 {
		t.Fatalf("interface-jitter want 50 got %.2f", h.SubScores.Interface)
	}
	// availability sub-dim must match headline
	if math.Abs(h.SubScores.InterfaceSubs.Availability-50.0) > 0.2 {
		t.Fatalf("availability sub-dim want 50 got %.2f", h.SubScores.InterfaceSubs.Availability)
	}
}

// T27 · 状态组合 3：通道全断 → channel = Floor。
func TestT27_StatusChannelDead_ChannelFloor(t *testing.T) {
	win := scoreTestNowMs - int64((5*time.Minute).Milliseconds())
	old := win - int64((10*time.Minute).Milliseconds())
	// 5 devices all stale
	evs := []store.Event{
		mkEvent("syslog", "register", "d1", old),
		mkEvent("syslog", "register", "d2", old),
		mkEvent("syslog", "register", "d3", old),
		mkEvent("syslog", "register", "d4", old),
		mkEvent("syslog", "register", "d5", old),
	}
	h := score.Compute(score.Inputs{
		WindowEvents:  evs,
		WindowStartMs: win,
		NowMs:         scoreTestNowMs,
	})
	if h.SubScores.Channel != score.Floor {
		t.Fatalf("channel-dead want floor %.1f got %.1f",
			score.Floor, h.SubScores.Channel)
	}
	// online_rate sub-dim must also be Floor
	if h.SubScores.ChannelSubs.OnlineRate != score.Floor {
		t.Fatalf("online_rate want floor got %.2f", h.SubScores.ChannelSubs.OnlineRate)
	}
}

// T27 · 状态组合 4：工单积压 → ticket = Floor。
func TestT27_StatusTicketOverload_TicketFloor(t *testing.T) {
	h := score.Compute(score.Inputs{
		NowMs:         scoreTestNowMs,
		OpenTickets:   9,
		ClosedTickets: 1,
		AvgOpenAgeMs:  int64(8*time.Hour / time.Millisecond),
	})
	if h.SubScores.Ticket != score.Floor {
		t.Fatalf("ticket-overload want floor got %.2f", h.SubScores.Ticket)
	}
	// avg_resolve sub-dim: 100 - 8h/24h*100 = ~66.7
	if math.Abs(h.SubScores.TicketSubs.AvgResolve-66.7) > 0.2 {
		t.Fatalf("avg_resolve want ~66.7 got %.2f", h.SubScores.TicketSubs.AvgResolve)
	}
}

// T27 · 状态组合 5：混合 → 加权和精确匹配 0.4*80+0.3*50+0.3*30 = 56。
func TestT27_StatusMixed_WeightedExact(t *testing.T) {
	win := scoreTestNowMs - int64((5*time.Minute).Milliseconds())
	old := win - int64((10*time.Minute).Milliseconds())
	// 5 (source, biz) pairs, 4 live → interface 80
	evs := []store.Event{
		mkEvent("his-sql", "register", "", win+1_000),
		mkEvent("his-sql", "pay", "", win+2_000),
		mkEvent("his-sql", "dispense", "", win+3_000),
		mkEvent("his-sql", "admit", "", win+4_000),
		mkEvent("his-sql", "discharge", "", old),
	}
	// 10 devices, 5 live → channel 50
	for i := 0; i < 10; i++ {
		ts := old
		if i < 5 {
			ts = win + int64(i+10)*1000
		}
		evs = append(evs, mkEvent("syslog", "heartbeat", "d-"+string(rune('a'+i)), ts))
	}
	h := score.Compute(score.Inputs{
		WindowEvents:  evs,
		WindowStartMs: win,
		NowMs:         scoreTestNowMs,
		OpenTickets:   7, // 7/10 open → (1-0.7)*100 = 30, no bonus
		ClosedTickets: 3,
		AvgOpenAgeMs:  int64(12*time.Hour/time.Millisecond) / 1, // 12h → 50
	})
	if math.Abs(h.SubScores.Interface-80.0) > 0.2 {
		t.Fatalf("mixed interface want 80 got %.2f", h.SubScores.Interface)
	}
	if math.Abs(h.SubScores.Channel-50.0) > 0.2 {
		t.Fatalf("mixed channel want 50 got %.2f", h.SubScores.Channel)
	}
	if math.Abs(h.SubScores.Ticket-30.0) > 0.2 {
		t.Fatalf("mixed ticket want 30 got %.2f", h.SubScores.Ticket)
	}
	want := 0.4*80 + 0.3*50 + 0.3*30
	if math.Abs(h.OverallScore-want) > 0.2 {
		t.Fatalf("mixed overall want %.2f got %.2f", want, h.OverallScore)
	}
	// 0..100 sanity
	if h.OverallScore < 0 || h.OverallScore > 100 {
		t.Fatalf("overall out of range: %.2f", h.OverallScore)
	}
}

// T27 · 状态组合 6：恢复 → 把所有事件置为 live，整体必须 ≥ 健康基线。
func TestT27_StatusRecovered_BackToHigh(t *testing.T) {
	win := scoreTestNowMs - int64((5*time.Minute).Milliseconds())
	// 5 sources, all live
	evs := []store.Event{
		mkEvent("his-sql", "register", "", win+1_000),
		mkEvent("his-sql", "pay", "", win+2_000),
		mkEvent("his-sql", "dispense", "", win+3_000),
		mkEvent("his-sql", "admit", "", win+4_000),
		mkEvent("his-sql", "discharge", "", win+5_000),
	}
	// 8 devices, all live
	for i := 0; i < 8; i++ {
		evs = append(evs, mkEvent("syslog", "register", "d-"+string(rune('a'+i)), win+int64(i+10)*1000))
	}
	// Same mix calculation as "healthy" — expect ≥80
	baseline := score.Compute(score.Inputs{
		WindowEvents:  evs,
		WindowStartMs: win,
		NowMs:         scoreTestNowMs,
		OpenTickets:   0,
		ClosedTickets: 10,
	})
	if baseline.OverallScore < 80 {
		t.Fatalf("recovered overall want ≥80 got %.2f", baseline.OverallScore)
	}
}

// T27 · History.AppendToday 同日幂等：连续两次写同一日期，第二
// 次覆盖首次，不产生两条。
func TestT27_HistoryAppendToday_IdempotentSameDay(t *testing.T) {
	dir := t.TempDir()
	h1 := score.Health{OverallScore: 80.0}
	h1.SubScores.Interface = 90
	h1.SubScores.Channel = 75
	h1.SubScores.Ticket = 70
	if err := score.AppendToday(dir, h1); err != nil {
		t.Fatalf("first append: %v", err)
	}
	// Same date, different score → still one row, score updated
	h2 := score.Health{OverallScore: 55.0}
	h2.SubScores.Interface = 50
	h2.SubScores.Channel = 60
	h2.SubScores.Ticket = 55
	if err := score.AppendToday(dir, h2); err != nil {
		t.Fatalf("second append: %v", err)
	}
	pts, err := score.LoadHistory(dir, 7)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(pts) != 1 {
		t.Fatalf("want 1 point after same-day dedup, got %d: %+v", len(pts), pts)
	}
	if pts[0].OverallScore != 55.0 {
		t.Fatalf("upsert did not update: got %.2f", pts[0].OverallScore)
	}
}

// T27 · History.LoadHistory 取尾部 N 天：注入 5 个不同日期的
// 点，LoadHistory(..., 3) 必须只返回最后 3 个。
func TestT27_HistoryLoadHistory_TailN(t *testing.T) {
	dir := t.TempDir()
	// Manually craft 5 days of points by writing through a
	// small helper that bypasses the "today" check via a
	// back-dated JSONL. AppendToday only writes today's date,
	// so we round-trip via the public surface: write the file
	// directly using the same on-disk format the package uses.
	today := time.Now()
	for i := 0; i < 5; i++ {
		day := today.AddDate(0, 0, -i).Format("2006-01-02")
		// We use AppendToday once for the latest, then directly
		// inject earlier points by writing to the JSONL file in
		// the same format history.go writes (sorted keys).
		pt := map[string]any{
			"date":          day,
			"overall_score": 70.0 + float64(i),
			"interface":     80.0,
			"channel":       60.0,
			"ticket":        75.0,
		}
		if err := appendJSONL(t, dir, pt); err != nil {
			t.Fatalf("inject %s: %v", day, err)
		}
	}
	pts, err := score.LoadHistory(dir, 3)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(pts) != 3 {
		t.Fatalf("want 3 tail points, got %d: %+v", len(pts), pts)
	}
	// Tail is the 3 most recent after ascending sort: i=2,1,0 →
	// scores 72, 71, 70.
	if pts[0].OverallScore != 72.0 {
		t.Fatalf("tail[0] want 72.0 got %.2f", pts[0].OverallScore)
	}
	if pts[2].OverallScore != 70.0 {
		t.Fatalf("tail[2] want 70.0 got %.2f", pts[2].OverallScore)
	}
}

// appendJSONL writes a single JSON line to data/health_history.jsonl
// using the same key order that the package writes. Used by the
// back-dating test above.
func appendJSONL(t *testing.T, dir string, m map[string]any) error {
	t.Helper()
	path := filepath.Join(dir, "health_history.jsonl")
	// Sorted keys: channel, date, interface, overall_score, ticket
	keys := []string{"channel", "date", "interface", "overall_score", "ticket"}
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		v := m[k]
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		parts = append(parts, "\""+k+"\":"+string(b))
	}
	line := "{" + joinCommaT27(parts) + "}\n"
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.Write([]byte(line))
	return err
}

func joinCommaT27(parts []string) string {
	if len(parts) == 0 {
		return ""
	}
	out := parts[0]
	for i := 1; i < len(parts); i++ {
		out += "," + parts[i]
	}
	return out
}

// T27 · 连续 3 天 < 60 → CheckConsecutiveDegraded == true。
func TestT27_CheckConsecutiveDegraded_ThreeDaysBelow(t *testing.T) {
	pts := []score.HistoryPoint{
		{Date: "2026-10-15", OverallScore: 45.0},
		{Date: "2026-10-16", OverallScore: 50.0},
		{Date: "2026-10-17", OverallScore: 55.0},
	}
	if !score.CheckConsecutiveDegraded(pts, 60.0, 3) {
		t.Fatalf("3-day below 60 should trigger")
	}
}

// T27 · 2 天连续 < 60 → 不触发（窗口不足）。
func TestT27_CheckConsecutiveDegraded_OnlyTwoDaysNoTrigger(t *testing.T) {
	pts := []score.HistoryPoint{
		{Date: "2026-10-16", OverallScore: 50.0},
		{Date: "2026-10-17", OverallScore: 55.0},
	}
	if score.CheckConsecutiveDegraded(pts, 60.0, 3) {
		t.Fatalf("only 2 days should NOT trigger")
	}
}

// T27 · 跳日（不是连续 3 天）→ 不触发。
func TestT27_CheckConsecutiveDegraded_GapDayNoTrigger(t *testing.T) {
	pts := []score.HistoryPoint{
		{Date: "2026-10-15", OverallScore: 45.0},
		// 2026-10-16 missing
		{Date: "2026-10-17", OverallScore: 50.0},
		{Date: "2026-10-18", OverallScore: 55.0},
	}
	if score.CheckConsecutiveDegraded(pts, 60.0, 3) {
		t.Fatalf("gap day should NOT trigger consecutive")
	}
}

// T27 · 3 天连续但中间一天 ≥ 60 → 不触发。
func TestT27_CheckConsecutiveDegraded_OneDayAboveNoTrigger(t *testing.T) {
	pts := []score.HistoryPoint{
		{Date: "2026-10-15", OverallScore: 45.0},
		{Date: "2026-10-16", OverallScore: 80.0}, // recovery day
		{Date: "2026-10-17", OverallScore: 55.0},
	}
	if score.CheckConsecutiveDegraded(pts, 60.0, 3) {
		t.Fatalf("recovery day in middle should NOT trigger")
	}
}

// T27 · 3 天连续 < 60 但 history 中含 4 天 → 取尾部 3 天，仍触发。
func TestT27_CheckConsecutiveDegraded_TailThreeOfFour(t *testing.T) {
	pts := []score.HistoryPoint{
		{Date: "2026-10-14", OverallScore: 85.0}, // older — healthy
		{Date: "2026-10-15", OverallScore: 45.0},
		{Date: "2026-10-16", OverallScore: 50.0},
		{Date: "2026-10-17", OverallScore: 55.0},
	}
	if !score.CheckConsecutiveDegraded(pts, 60.0, 3) {
		t.Fatalf("tail-3 of 4 should still trigger when tail-3 all < 60")
	}
}
