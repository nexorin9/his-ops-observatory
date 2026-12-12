// Package weekly — aggregate.go: T26 7-day rollup for the 周一 09:00
// cron + the /api/weekly-draft endpoint.
//
// 设计要点:
//
//  1. 3 个轴分别来自不同数据源,但拼成同一种「周报切片」 —
//     - biz_type (业务域) ← events
//     - system  (责任方) ← incidents.System + tickets.Axis
//     - state   (状态)   ← tickets.State
//     不强行把三个轴都从同一个表 group,避免为了对齐丢精度。
//
//  2. Aggregate 是纯函数 — 输入是已经查出来的 4 类行 + 时间窗 +
//     上周对照数据,输出是 Summary。无 DB / 文件 I/O,单测可直
//     接喂数据,不需要 sqlite 替身。文件 I/O 全部放在 Render 之
//     后的 cron / handler 层。
//
//  3. 7 日窗口与「上周 7 日」窗口都交给调用方准备 — 避免
//     Aggregate 内嵌时间逻辑,这样单测可以把 FromMs/ToMs 写死。
//
// 4. 中文标签写死在结构体里 — 周报是给 院内 OA / 微信群 / 邮件
//    阅读的,运营 / 医保办 / 信息科一眼能看懂,不必再去查 mapping。
package weekly

import (
	"sort"
	"time"

	"his-ops-observatory/internal/correlation"
	"his-ops-observatory/internal/detect"
	"his-ops-observatory/internal/store"
	"his-ops-observatory/internal/ticket"
)

// Window is the time slice the aggregator is asked to summarise.
// FromMs / ToMs are inclusive (ms, UTC). PrevFromMs / PrevToMs
// are the matching 7-day slice one week earlier so the summary
// can show week-over-week deltas without a second call.
type Window struct {
	FromMs     int64
	ToMs       int64
	PrevFromMs int64
	PrevToMs   int64
	Label      string // e.g. "2026-W42" — used in the title + filename
}

// Input bundles the four data sources already loaded by the caller
// (cron or /api/weekly-draft handler). All four are sliced to the
// 7-day window; the Prev* fields are the matching slice one week
// earlier for week-over-week deltas.
type Input struct {
	Win          Window
	Events       []store.Event
	Alerts       []detect.Alert
	Tickets      []ticket.Ticket
	Incidents    []correlation.Incident
	PrevEvents   []store.Event
	PrevAlerts   []detect.Alert
	PrevTickets  []ticket.Ticket
	PrevIncidents []correlation.Incident
}

// BizRow is one row of the 业务域 / biz_type table.
type BizRow struct {
	BizType        string
	EventCount     int64
	AmountFenTotal int64
	PrevCount      int64
	CountDelta     int64 // current - previous
	CountDeltaPct  float64 // 0 if previous=0
	AlertCount     int64
	IncidentCount  int64
}

// SysRow is one row of the 责任方 / system table. The system label
// for an incident is its inferred `System` field; for a ticket it
// is the `Subject` (the most useful "who owns this" string we
// have on hand without joining to a CMDB). We collapse both into
// the same column and add a separate TicketCount + IncidentCount
// so the on-call can see the workload split.
type SysRow struct {
	System        string
	IncidentCount int64
	TicketCount   int64
	PrevIncident  int64
	IncidentDelta int64
}

// StateRow is one row of the 状态 / state table. States are
// the ticket state machine (new / triaged / dispatched /
// resolved / closed).
type StateRow struct {
	State     string
	Count     int64
	PrevCount int64
	Delta     int64
}

// KeyEvent is a 1-line summary of one alert or incident that
// rose to the top of the week (severity = crit, or incident
// tag matched). The summary surface caps the list at TopN so
// the Markdown table stays scannable.
type KeyEvent struct {
	Kind      string // alert | incident
	Axis      string
	Subject   string
	Severity  string
	DetectedAtMs int64
	Summary   string
}

// DailyPoint is one bucket of the ASCII mini-bar — events per
// day over the 7-day window.
type DailyPoint struct {
	Day   string // YYYY-MM-DD
	Count int64
	Alerts int64
}

// Summary is the in-memory shape Render turns into Markdown.
type Summary struct {
	Window       Window
	GeneratedMs  int64
	TotalEvents  int64
	TotalAlerts  int64
	TotalTickets int64
	TotalIncidents int64
	PrevTotalEvents  int64
	PrevTotalAlerts  int64
	PrevTotalTickets int64
	PrevTotalIncidents int64
	Biz   []BizRow
	Sys   []SysRow
	State []StateRow
	Keys  []KeyEvent
	Daily []DailyPoint
}

// Aggregate is the pure aggregator. It takes Input and returns a
// fully-populated Summary. It NEVER touches the filesystem or
// network — render + write are separate steps.
func Aggregate(in Input) Summary {
	s := Summary{
		Window:               in.Win,
		TotalEvents:          sumEventCount(in.Events),
		TotalAlerts:          int64(len(in.Alerts)),
		TotalTickets:         int64(len(in.Tickets)),
		TotalIncidents:       int64(len(in.Incidents)),
		PrevTotalEvents:      sumEventCount(in.PrevEvents),
		PrevTotalAlerts:      int64(len(in.PrevAlerts)),
		PrevTotalTickets:     int64(len(in.PrevTickets)),
		PrevTotalIncidents:   int64(len(in.PrevIncidents)),
	}
	s.Biz = buildBizRows(in.Events, in.Alerts, in.Incidents,
		in.PrevEvents)
	s.Sys = buildSysRows(in.Incidents, in.Tickets, in.PrevIncidents)
	s.State = buildStateRows(in.Tickets, in.PrevTickets)
	s.Keys = pickKeyEvents(in.Alerts, in.Incidents, 8)
	s.Daily = buildDaily(in.Events, in.Alerts, in.Win.FromMs)
	return s
}

// sumEventCount adds the per-row Count column. Events use the
// aggregate counter; the dedup logic at the store layer has
// already collapsed same-second duplicates.
func sumEventCount(rows []store.Event) int64 {
	var n int64
	for _, e := range rows {
		n += e.Count
	}
	return n
}

// buildBizRows groups events by biz_type and folds in the
// alert / incident counts that share the same biz label, so
// one row tells the on-call "this 业务域 的事件量 + 触发了多少
// 告警 / 关联事件". Week-over-week delta is on event count.
func buildBizRows(events []store.Event, alerts []detect.Alert,
	incidents []correlation.Incident, prevEvents []store.Event) []BizRow {

	type acc struct {
		row BizRow
	}
	m := map[string]*acc{}
	get := func(k string) *acc {
		if a, ok := m[k]; ok {
			return a
		}
		a := &acc{row: BizRow{BizType: k}}
		m[k] = a
		return a
	}
	for _, e := range events {
		a := get(e.BizType)
		a.row.EventCount += e.Count
		a.row.AmountFenTotal += e.AmountTotal
	}
	for _, al := range alerts {
		// The rate axis uses biz_type as subject; interface /
		// channel axes use device_id, which is not 1:1 with
		// biz_type. We only count the rate-axis alerts here so
		// the 业务域 表 stays meaningful.
		if al.Axis == "rate" {
			a := get(al.Subject)
			a.row.AlertCount++
		}
	}
	for _, inc := range incidents {
		// Incidents always carry an inferred biz_type (rate axis
		// only — interface/channel incidents are tagged with an
		// empty biz). Empty biz is collapsed into the
		// "未分类" row so the table does not have a leading
		// blank column.
		key := inc.BizType
		if key == "" {
			key = "未分类"
		}
		a := get(key)
		a.row.IncidentCount++
	}
	// Previous-week event counts only — alerts / incidents are
	// less stable and the on-call primarily reads events for
	// trend.
	for _, e := range prevEvents {
		a := get(e.BizType)
		a.row.PrevCount += e.Count
	}
	out := make([]BizRow, 0, len(m))
	for _, a := range m {
		a.row.CountDelta = a.row.EventCount - a.row.PrevCount
		if a.row.PrevCount > 0 {
			a.row.CountDeltaPct = float64(a.row.CountDelta) /
				float64(a.row.PrevCount) * 100.0
		}
		out = append(out, a.row)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].EventCount != out[j].EventCount {
			return out[i].EventCount > out[j].EventCount
		}
		return out[i].BizType < out[j].BizType
	})
	return out
}

// buildSysRows groups incidents by System and tickets by Subject
// into one 责任方 view. "System" is the operator-readable label
// already inferred by the correlation engine (e.g.
// "his-register-interface", "lis-printer-channel"). Empty
// values collapse into "未指派" so the table does not start
// with a blank column.
func buildSysRows(incidents []correlation.Incident,
	tickets []ticket.Ticket,
	prevIncidents []correlation.Incident) []SysRow {

	type acc struct {
		row SysRow
	}
	m := map[string]*acc{}
	get := func(k string) *acc {
		if a, ok := m[k]; ok {
			return a
		}
		a := &acc{row: SysRow{System: k}}
		m[k] = a
		return a
	}
	for _, inc := range incidents {
		key := inc.System
		if key == "" {
			key = "未指派"
		}
		a := get(key)
		a.row.IncidentCount++
	}
	for _, t := range tickets {
		key := t.Subject
		if key == "" {
			key = "未指派"
		}
		// Skip closed/resolved tickets that haven't moved this
		// week — including them would inflate the "this week's
		// 责任方 工作量" with stale rows. We keep all
		// non-terminal states.
		switch t.State {
		case ticket.StateClosed, ticket.StateResolved:
			// still count, but the on-call knows "closed" rows
			// here are week-end; we keep them in the table for
			// a complete picture (the 状态 表 covers the
			// pure-state breakdown).
		}
		a := get(key)
		a.row.TicketCount++
	}
	for _, inc := range prevIncidents {
		key := inc.System
		if key == "" {
			key = "未指派"
		}
		a := get(key)
		a.row.PrevIncident++
	}
	out := make([]SysRow, 0, len(m))
	for _, a := range m {
		a.row.IncidentDelta = a.row.IncidentCount - a.row.PrevIncident
		out = append(out, a.row)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].IncidentCount != out[j].IncidentCount {
			return out[i].IncidentCount > out[j].IncidentCount
		}
		return out[i].System < out[j].System
	})
	return out
}

// buildStateRows groups tickets by their State field, sorted
// new → triaged → dispatched → resolved → closed so the table
// reads left-to-right as the lifecycle progresses.
func buildStateRows(tickets []ticket.Ticket, prev []ticket.Ticket) []StateRow {
	order := []string{
		string(ticket.StateNew),
		string(ticket.StateTriaged),
		string(ticket.StateDispatched),
		string(ticket.StateResolved),
		string(ticket.StateClosed),
	}
	cur := map[string]int64{}
	for _, t := range tickets {
		cur[string(t.State)]++
	}
	pv := map[string]int64{}
	for _, t := range prev {
		pv[string(t.State)]++
	}
	out := make([]StateRow, 0, len(order))
	for _, st := range order {
		row := StateRow{State: st, Count: cur[st], PrevCount: pv[st]}
		row.Delta = row.Count - row.PrevCount
		out = append(out, row)
	}
	return out
}

// pickKeyEvents keeps the top-N most "important" events of the
// week. Importance ranking:
//   1. incidents first (they already imply ≥3 correlated alerts)
//   2. then crit alerts
//   3. then warn alerts
// The cap is N so the Markdown section is bounded.
func pickKeyEvents(alerts []detect.Alert,
	incidents []correlation.Incident, topN int) []KeyEvent {

	if topN <= 0 {
		topN = 8
	}
	out := make([]KeyEvent, 0, topN)
	for _, inc := range incidents {
		if len(out) >= topN {
			break
		}
		out = append(out, KeyEvent{
			Kind: "incident",
			Axis: "",
			Subject: inc.System,
			Severity: inc.Severity,
			DetectedAtMs: inc.DetectedAt.UnixMilli(),
			Summary: incidentSummary(inc),
		})
	}
	if len(out) < topN {
		// Sort alerts by severity (crit > warn > info) then
		// by detected time.
		sorted := make([]detect.Alert, len(alerts))
		copy(sorted, alerts)
		sort.Slice(sorted, func(i, j int) bool {
			ri := alertSevRank(sorted[i].Severity)
			rj := alertSevRank(sorted[j].Severity)
			if ri != rj {
				return ri < rj
			}
			return sorted[i].DetectedAt.After(sorted[j].DetectedAt)
		})
		for _, al := range sorted {
			if len(out) >= topN {
				break
			}
			out = append(out, KeyEvent{
				Kind: "alert",
				Axis: al.Axis,
				Subject: al.Subject,
				Severity: al.Severity,
				DetectedAtMs: al.DetectedAt.UnixMilli(),
				Summary: al.Message,
			})
		}
	}
	return out
}

// alertSevRank maps severity to a sort key. Lower = higher
// importance, so crit (0) lands first.
func alertSevRank(sev string) int {
	switch sev {
	case "crit":
		return 0
	case "warn":
		return 1
	case "info":
		return 2
	default:
		return 3
	}
}

// incidentSummary builds a 1-line Chinese summary of an incident.
// We do not have a free-form message in the schema, so we
// describe the inferred shape: system + tag + alert count.
func incidentSummary(inc correlation.Incident) string {
	tag := inc.Tag
	if tag == "" {
		tag = "未分类"
	}
	sys := inc.System
	if sys == "" {
		sys = "未指派"
	}
	if len(inc.AlertIdems) <= 1 {
		return "关联事件 (" + tag + ") @ " + sys
	}
	return "级联事件 x " + itoa(len(inc.AlertIdems)) + " (" + tag + ") @ " + sys
}

// itoa is a tiny helper to avoid pulling strconv into a
// package that already imports time + sort.
func itoa(n int) string {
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

// buildDaily produces one DailyPoint per calendar day in the
// 7-day window, in chronological order. Days with no events
// still appear (Count=0) so the bar chart does not collapse.
func buildDaily(events []store.Event, alerts []detect.Alert,
	fromMs int64) []DailyPoint {

	if fromMs <= 0 {
		return nil
	}
	const dayMs = int64(24 * 60 * 60 * 1000)
	loc := time.UTC
	out := make([]DailyPoint, 7)
	base := time.UnixMilli(fromMs).In(loc)
	for i := 0; i < 7; i++ {
		d := base.Add(time.Duration(i) * 24 * time.Hour)
		out[i] = DailyPoint{
			Day: d.Format("2006-01-02"),
		}
	}
	for _, e := range events {
		idx := (e.TsMs - fromMs) / dayMs
		if idx < 0 || idx >= 7 {
			continue
		}
		out[idx].Count += e.Count
	}
	for _, al := range alerts {
		ms := al.DetectedAt.UnixMilli()
		idx := (ms - fromMs) / dayMs
		if idx < 0 || idx >= 7 {
			continue
		}
		out[idx].Alerts++
	}
	return out
}
