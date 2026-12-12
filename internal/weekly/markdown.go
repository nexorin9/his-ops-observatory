// Package weekly — markdown.go: T26 Markdown render for the
// 7-day summary. Render is a pure function: same Summary in,
// same string out, no time.Now, no filesystem, no network.
// That's the contract the unit test depends on.
//
// 输出样式遵循 院内 周一 OA 简报 习惯:
//   1. 标题 + 周次 + 时间范围
//   2. 一段 「本周概览」 总结(数字+环比)
//   3. 三张表 (业务域 / 责任方 / 状态)
//   4. 关键事件(alert + incident top-N)
//   5. 7 日事件量 ASCII mini-bar
//   6. 趋势文字说明(给 科长 / 主任 一眼读懂的句子)
//
// 不写代码块 — 复制到 OA / 微信 / 邮件 时排版不乱。
package weekly

import (
	"fmt"
	"strings"
	"time"
)

// Render turns a Summary into a Markdown string. No I/O.
func Render(s Summary) string {
	var b strings.Builder
	writeHeader(&b, s)
	writeOverview(&b, s)
	writeBizTable(&b, s)
	writeSysTable(&b, s)
	writeStateTable(&b, s)
	writeKeyEvents(&b, s)
	writeTrend(&b, s)
	writeDaily(&b, s)
	writeFooter(&b, s)
	return b.String()
}

func writeHeader(b *strings.Builder, s Summary) {
	b.WriteString("# HIS 业务运行周报 — ")
	b.WriteString(s.Window.Label)
	b.WriteString("\n\n")
	b.WriteString("- 时间窗口: ")
	b.WriteString(formatRange(s.Window.FromMs, s.Window.ToMs))
	b.WriteString("\n- 上一对照窗口: ")
	b.WriteString(formatRange(s.Window.PrevFromMs, s.Window.PrevToMs))
	b.WriteString("\n- 草稿生成: ")
	b.WriteString(time.UnixMilli(s.GeneratedMs).UTC().
		Format("2006-01-02 15:04 MST"))
	b.WriteString("\n\n")
}

func writeOverview(b *strings.Builder, s Summary) {
	b.WriteString("## 本周概览\n\n")
	b.WriteString("| 指标 | 本周 | 上周 | 环比 |\n")
	b.WriteString("| --- | ---: | ---: | ---: |\n")
	b.WriteString(fmt.Sprintf("| 事件量(条) | %s | %s | %s |\n",
		formatInt(s.TotalEvents), formatInt(s.PrevTotalEvents),
		formatDelta(s.TotalEvents, s.PrevTotalEvents)))
	b.WriteString(fmt.Sprintf("| 告警数 | %s | %s | %s |\n",
		formatInt(s.TotalAlerts), formatInt(s.PrevTotalAlerts),
		formatDelta(s.TotalAlerts, s.PrevTotalAlerts)))
	b.WriteString(fmt.Sprintf("| 工单数 | %s | %s | %s |\n",
		formatInt(s.TotalTickets), formatInt(s.PrevTotalTickets),
		formatDelta(s.TotalTickets, s.PrevTotalTickets)))
	b.WriteString(fmt.Sprintf("| 关联事件 | %s | %s | %s |\n",
		formatInt(s.TotalIncidents), formatInt(s.PrevTotalIncidents),
		formatDelta(s.TotalIncidents, s.PrevTotalIncidents)))
	b.WriteString("\n")
}

func writeBizTable(b *strings.Builder, s Summary) {
	b.WriteString("## 业务域 (biz_type) 维度\n\n")
	if len(s.Biz) == 0 {
		b.WriteString("_本周无事件数据_\n\n")
		return
	}
	b.WriteString("| 业务域 | 事件量 | 上周 | 环比 | 告警 | 关联事件 | 金额(分) |\n")
	b.WriteString("| --- | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	for _, r := range s.Biz {
		b.WriteString(fmt.Sprintf("| %s | %s | %s | %s | %s | %s | %s |\n",
			r.BizType,
			formatInt(r.EventCount),
			formatInt(r.PrevCount),
			formatDeltaPct(r.CountDeltaPct),
			formatInt(r.AlertCount),
			formatInt(r.IncidentCount),
			formatInt(r.AmountFenTotal),
		))
	}
	b.WriteString("\n")
}

func writeSysTable(b *strings.Builder, s Summary) {
	b.WriteString("## 责任方 (system) 维度\n\n")
	if len(s.Sys) == 0 {
		b.WriteString("_本周无关联事件 / 工单数据_\n\n")
		return
	}
	b.WriteString("| 责任方 | 关联事件 | 工单 | 上周事件 | 环比 |\n")
	b.WriteString("| --- | ---: | ---: | ---: | ---: |\n")
	for _, r := range s.Sys {
		b.WriteString(fmt.Sprintf("| %s | %s | %s | %s | %s |\n",
			r.System,
			formatInt(r.IncidentCount),
			formatInt(r.TicketCount),
			formatInt(r.PrevIncident),
			formatDelta(r.IncidentCount, r.PrevIncident),
		))
	}
	b.WriteString("\n")
}

func writeStateTable(b *strings.Builder, s Summary) {
	b.WriteString("## 工单状态分布\n\n")
	if len(s.State) == 0 {
		b.WriteString("_本周无工单数据_\n\n")
		return
	}
	b.WriteString("| 状态 | 本周 | 上周 | 环比 |\n")
	b.WriteString("| --- | ---: | ---: | ---: |\n")
	for _, r := range s.State {
		b.WriteString(fmt.Sprintf("| %s | %s | %s | %s |\n",
			stateLabel(r.State),
			formatInt(r.Count),
			formatInt(r.PrevCount),
			formatDelta(r.Count, r.PrevCount),
		))
	}
	b.WriteString("\n")
}

func writeKeyEvents(b *strings.Builder, s Summary) {
	b.WriteString("## 关键事件 (top ")
	fmt.Fprintf(b, "%d", len(s.Keys))
	b.WriteString(")\n\n")
	if len(s.Keys) == 0 {
		b.WriteString("_本周无关键事件_\n\n")
		return
	}
	b.WriteString("| 类别 | 轴 | 对象 | 严重度 | 触发时间 | 摘要 |\n")
	b.WriteString("| --- | --- | --- | --- | --- | --- |\n")
	for _, k := range s.Keys {
		b.WriteString(fmt.Sprintf("| %s | %s | %s | %s | %s | %s |\n",
			kindLabel(k.Kind),
			emptyDash(k.Axis),
			emptyDash(k.Subject),
			emptyDash(k.Severity),
			time.UnixMilli(k.DetectedAtMs).UTC().
				Format("01-02 15:04"),
			emptyDash(k.Summary),
		))
	}
	b.WriteString("\n")
}

func writeTrend(b *strings.Builder, s Summary) {
	b.WriteString("## 趋势说明\n\n")
	if s.TotalEvents == 0 && s.TotalAlerts == 0 {
		b.WriteString("- 本周系统基本平稳,无可比对趋势。\n")
		return
	}
	// One short bullet per signal worth pointing at. Avoid
	// fabricating nuance — only the items the operator can
	// cross-reference against the 业务域 / 责任方 tables.
	if d := s.TotalEvents - s.PrevTotalEvents; d != 0 {
		dir := "上升"
		if d < 0 {
			dir = "下降"
		}
		fmt.Fprintf(b, "- 事件量较上周%s %s 条(%.1f%%)。\n",
			dir, formatInt(d), pct(d, s.PrevTotalEvents))
	}
	if d := s.TotalIncidents - s.PrevTotalIncidents; d != 0 {
		dir := "上升"
		if d < 0 {
			dir = "下降"
		}
		fmt.Fprintf(b, "- 关联事件较上周%s %s 起,需关注 责任方 表中前列对象。\n",
			dir, formatInt(d))
	}
	// Top-1 biz spike: did any single 业务域 swing > 30%?
	for _, r := range s.Biz {
		if r.PrevCount == 0 && r.EventCount == 0 {
			continue
		}
		if absPct(r.CountDeltaPct) >= 30.0 {
			dir := "上升"
			if r.CountDelta < 0 {
				dir = "下降"
			}
			fmt.Fprintf(b, "- %s 业务量较上周%s %.1f%%,建议核对前置环节。\n",
				r.BizType, dir, r.CountDeltaPct)
		}
	}
	// Top-1 system load: who owns the most incidents.
	if len(s.Sys) > 0 {
		top := s.Sys[0]
		if top.IncidentCount > 0 {
			fmt.Fprintf(b, "- 本周 %s 关联事件最多(%s 起),建议本周督办。\n",
				top.System, formatInt(top.IncidentCount))
		}
	}
	if s.TotalTickets > 0 {
		// Open-ticket warning.
		var open int64
		for _, r := range s.State {
			if r.State == "new" || r.State == "triaged" || r.State == "dispatched" {
				open += r.Count
			}
		}
		if open > 0 {
			fmt.Fprintf(b, "- 当前仍有 %s 张工单处于未关闭状态,详见 状态 表。\n",
				formatInt(open))
		}
	}
	b.WriteString("\n")
}

func writeDaily(b *strings.Builder, s Summary) {
	b.WriteString("## 7 日事件量分布\n\n")
	if len(s.Daily) == 0 {
		b.WriteString("_无日级数据_\n\n")
		return
	}
	var maxN int64
	for _, d := range s.Daily {
		if d.Count > maxN {
			maxN = d.Count
		}
	}
	if maxN == 0 {
		b.WriteString("_本周 7 日无任何事件。_\n\n")
		return
	}
	const barWidth = 24
	b.WriteString("```\n")
	for _, d := range s.Daily {
		n := d.Count * barWidth / maxN
		if n < 0 {
			n = 0
		}
		if n > barWidth {
			n = barWidth
		}
		fmt.Fprintf(b, "%s | %s %s  alerts=%s\n",
			d.Day,
			strings.Repeat("█", int(n)),
			strings.Repeat("·", barWidth-int(n)),
			formatInt(d.Alerts),
		)
	}
	b.WriteString("```\n\n")
}

func writeFooter(b *strings.Builder, s Summary) {
	b.WriteString("---\n\n")
	b.WriteString("_本报告由 his-ops-observatory 自动汇总,可直接转发到 院内 OA / 微信群 / 邮件。_\n")
	b.WriteString("_数据来源: 事件 store + 告警 detect_alerts.jsonl + 工单 tickets.db + 关联事件 incidents.db。_\n")
}

// --- small helpers ---

func formatInt(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	digits := itoa(int(n))
	// Insert thousand separators from the right.
	out := []byte(digits)
	for i := len(out) - 3; i > 0; i -= 3 {
		out = append(out[:i+1], append([]byte{','}, out[i+1:]...)...)
	}
	if neg {
		return "-" + string(out)
	}
	return string(out)
}

func formatDelta(cur, prev int64) string {
	d := cur - prev
	if d == 0 {
		return "0"
	}
	sign := "+"
	if d < 0 {
		sign = "-"
		d = -d
	}
	if prev == 0 {
		return sign + formatInt(d) + " (新)"
	}
	return sign + formatInt(d) +
		fmt.Sprintf(" (%.1f%%)", pct(d, prev))
}

func formatDeltaPct(p float64) string {
	if p == 0 {
		return "0"
	}
	sign := "+"
	if p < 0 {
		sign = "-"
		p = -p
	}
	return fmt.Sprintf("%s%.1f%%", sign, p)
}

func pct(d, base int64) float64 {
	if base == 0 {
		return 0
	}
	return float64(d) / float64(base) * 100.0
}

func absPct(p float64) float64 {
	if p < 0 {
		return -p
	}
	return p
}

func formatRange(fromMs, toMs int64) string {
	if fromMs <= 0 || toMs <= 0 {
		return "—"
	}
	a := time.UnixMilli(fromMs).UTC().Format("2006-01-02 15:04")
	b := time.UnixMilli(toMs).UTC().Format("2006-01-02 15:04")
	return a + " ~ " + b
}

func stateLabel(s string) string {
	switch s {
	case "new":
		return "待分诊 (new)"
	case "triaged":
		return "已分诊 (triaged)"
	case "dispatched":
		return "已派单 (dispatched)"
	case "resolved":
		return "已解决 (resolved)"
	case "closed":
		return "已关闭 (closed)"
	default:
		return s
	}
}

func kindLabel(k string) string {
	switch k {
	case "alert":
		return "告警"
	case "incident":
		return "关联事件"
	default:
		return k
	}
}

func emptyDash(s string) string {
	if strings.TrimSpace(s) == "" {
		return "—"
	}
	return s
}
