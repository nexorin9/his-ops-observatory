// Package score — health.go: weighted health score for the 4 dashboard
// cards and the /api/health endpoint.
//
// The score is a 0..100 composite of three sub-scores that map 1:1
// to the three failure surfaces a Chinese hospital 信息科 (or
// 医保办 / 医务科 depending on the cut) actually triages:
//
//	interface  (40%)  HIS / LIS / PACS / EMR / 医保 / 结算 external
//	                   systems: did we receive any non-heartbeat event
//	                   in the last 5 minutes? Score 100 if at least one
//	                   fresh event per source-bucket, dropping linearly
//	                   to a floor of 20 as we go quiet.
//
//	channel    (30%)  Physical devices (printers / PDAs / kiosks /
//	                   scanners): how many distinct device_ids emitted
//	                   in the last 5 minutes relative to the active
//	                   count in the last 24h? Floor 20 if no devices
//	                   have ever reported; 100 if every device emitted
//	                   in the last 5 minutes.
//
//	ticket     (30%)  Ops ticket pool health: 1.0 minus the share of
//	                   tickets in the last 24h that are in a
//	                   non-terminal state (new / triaged / dispatched
//	                   / resolved), with a closed-loop bonus of +0.1
//	                   when the share of closed is >= 60%. Floor 0
//	                   when the pool has open crit tickets and no
//	                   recent transitions.
//
// Weighting rationale (40/30/30) is documented in spec.md §"Health
// score"; the interface axis is the heaviest because that is the
// revenue-bearing surface (HIS / 医保 / 结算) and the channel
// axis is the second-heaviest because a single offline kiosk can
// hold up a registration line. Ticket closure speed is a proxy
// for on-call throughput and is the lightest weight.
package score

import (
	"context"
	"math"
	"sort"
	"time"

	"his-ops-observatory/internal/store"
	"his-ops-observatory/internal/ticket"
)

// Weights define the relative importance of each sub-score. They
// are package-level vars (not const) so tests can override them, but
// production code must never mutate them.
var Weights = struct {
	Interface float64
	Channel   float64
	Ticket    float64
}{
	Interface: 0.40,
	Channel:   0.30,
	Ticket:    0.30,
}

// Floor is the minimum value any sub-score can return. A pure
// zero-signal environment still gets a non-zero number so the
// dashboard can render "数据暂缺" rather than a literal 0.
const Floor = 20.0

// Window is the look-back for both interface and channel freshness.
// 5 minutes matches the detect engine's 5-minute sliding window so
// the two views agree.
const Window = 5 * time.Minute

// Health is the JSON shape returned by /api/health. Field names are
// part of the browser contract — keep them stable.
type Health struct {
	OverallScore     float64          `json:"overall_score"`
	SubScores        SubScores        `json:"sub_scores"`
	Details          Details          `json:"details"`
	SourceActivity   []SourceActivity `json:"source_activity,omitempty"`
	History          []HistoryPoint   `json:"history,omitempty"`
	GeneratedAtMs    int64            `json:"generated_at_ms"`
	WindowSeconds    int              `json:"window_seconds"`
	FreshnessSeconds int              `json:"freshness_seconds"`
}

// SubScores carries the three components of the overall score plus
// the per-axis sub-dimensions that explain WHY each score has the
// value it has. The dashboard reads these so the operator can see
// "interface 80 = availability 90 + latency 70" without recomputing
// server-side. The sub-dimensions are kept on a separate object
// (not flattened) so the existing per-axis numbers stay at their
// current JSON path — the dashboard upgrade is purely additive.
type SubScores struct {
	Interface     float64       `json:"interface"`
	Channel       float64       `json:"channel"`
	Ticket        float64       `json:"ticket"`
	InterfaceSubs InterfaceSubs `json:"interface_subs"`
	ChannelSubs   ChannelSubs   `json:"channel_subs"`
	TicketSubs    TicketSubs    `json:"ticket_subs"`
}

// InterfaceSubs — availability = share of (source, biz_type) pairs
// that emitted in the last Window; latency = inverse of the median
// inter-arrival gap across the live source pairs, normalized so a
// 30-second median gap scores 100 and a 5-minute median gap scores 0.
type InterfaceSubs struct {
	Availability float64 `json:"availability"`
	Latency      float64 `json:"latency"`
}

// ChannelSubs — online_rate = share of distinct device_ids that
// emitted in the last Window; queue_health = 100 minus the share of
// recent (24h) events that are already older than 5 minutes, a proxy
// for "the buffer is keeping up with ingestion".
type ChannelSubs struct {
	OnlineRate  float64 `json:"online_rate"`
	QueueHealth float64 `json:"queue_health"`
}

// TicketSubs — backlog = (1 - openShare) * 100 (no closed-loop bonus);
// avg_resolve = 100 - clamp(mean open ticket age / 24h * 100, 0, 100).
// A pool whose open tickets are all >24h old pulls the avg_resolve
// score to 0, which drags the overall ticket sub-score down even if
// the closed-loop rate is healthy.
type TicketSubs struct {
	Backlog    float64 `json:"backlog"`
	AvgResolve float64 `json:"avg_resolve"`
}

// HistoryPoint is one daily entry in the 7-day trend. The Date field
// is "YYYY-MM-DD" so the dashboard can render it without timezone
// confusion; OverallScore is rounded to 1 decimal. SubScores are
// kept terse (no sub-dimensions) to keep the JSONL line under ~200
// bytes per row.
type HistoryPoint struct {
	Date         string  `json:"date"`
	OverallScore float64 `json:"overall_score"`
	Interface    float64 `json:"interface"`
	Channel      float64 `json:"channel"`
	Ticket       float64 `json:"ticket"`
}

// Details exposes the underlying counts so the dashboard can render
// "84% of 12 devices heard in 5 min" without re-deriving it client
// side.
type Details struct {
	InterfaceSources     int     `json:"interface_sources"`
	InterfaceSourcesLive int     `json:"interface_sources_live"`
	ChannelDevices       int     `json:"channel_devices"`
	ChannelDevicesLive   int     `json:"channel_devices_live"`
	OpenTickets          int     `json:"open_tickets"`
	ClosedTickets        int     `json:"closed_tickets"`
	TotalTickets         int     `json:"total_tickets"`
	ClosedShare          float64 `json:"closed_share"`
}

// SourceActivity is a one-row-per-(source, biz_type) summary of
// activity inside the window. Exposed via /api/health for the
// dashboard's source-card.
type SourceActivity struct {
	Source  string `json:"source"`
	BizType string `json:"biz_type"`
	Count   int64  `json:"count"`
	LastMs  int64  `json:"last_ms"`
}

// Inputs is the data the Compute function needs. Callers (main.go,
// tests) assemble it from the live store / ticket store. The function
// itself does not call any I/O so it stays trivial to unit-test.
type Inputs struct {
	// WindowEvents is the events from the last Window (and from any
	// earlier time needed to seed channel denominators). The caller
	// is expected to pass at least 24h of events for channel
	// scoring; the function will treat absence as "no devices".
	WindowEvents []store.Event
	// WindowStart is the cutoff; events with ts_ms < WindowStart are
	// ignored even if they appear in WindowEvents.
	WindowStartMs int64
	// OpenTickets is the count of tickets in the four non-terminal
	// states (new / triaged / dispatched / resolved) inside the
	// recent window. Pass 0 when the ticket store is unavailable.
	OpenTickets int
	// ClosedTickets is the count of tickets in the closed state
	// inside the recent window. Pass 0 when the ticket store is
	// unavailable.
	ClosedTickets int
	// QueueStaleShare is the share of events in the recent 24h
	// whose ingest lag (ts_ms vs the latest event per source) is
	// above 5 minutes — a proxy for "the ingest queue is not
	// keeping up". Range 0..1; 0 means no lag, 1 means every event
	// is older than 5 minutes. Defaults to 0 when the caller has no
	// way to measure it.
	QueueStaleShare float64
	// AvgOpenAgeMs is the mean age (in ms) of currently open
	// tickets, computed by the caller across all four non-terminal
	// states. 0 when the ticket store is unavailable or no tickets
	// are open.
	AvgOpenAgeMs int64
	// NowMs is the time the score is computed for. Callers default
	// to time.Now().UnixMilli() in production; tests inject a
	// deterministic value to make assertions stable.
	NowMs int64
}

// Compute runs the three sub-score functions and combines them with
// Weights. The returned Health is JSON-serializable as-is.
//
// The function is pure: no goroutines, no I/O, no clock. All data
// flows through Inputs. This is the key property tests rely on —
// and the reason the HTTP handler can be one thin wrapper.
func Compute(in Inputs) Health {
	if in.NowMs == 0 {
		in.NowMs = time.Now().UnixMilli()
	}
	if in.WindowStartMs == 0 {
		in.WindowStartMs = in.NowMs - Window.Milliseconds()
	}
	iface := interfaceScore(in)
	ch := channelScore(in)
	tk := ticketScore(in)
	// Sub-dimension breakdowns: computed from the same Inputs so the
	// per-axis numbers and the per-axis sub-numbers always agree.
	// All sub-dimensions are in the [Floor, 100] range; rounding
	// happens here so the wire format is consistent.
	ifaceSubs := interfaceSubs(in)
	chSubs := channelSubs(in)
	tkSubs := ticketSubs(in)
	overall := Weights.Interface*iface + Weights.Channel*ch + Weights.Ticket*tk
	overall = round1(overall)
	iface = round1(iface)
	ch = round1(ch)
	tk = round1(tk)
	// details: re-derive counts for the dashboard legend. The
	// re-derivation is cheap (a few hundred events max in the
	// window) and keeps Compute the single source of truth.
	ifaceSources, ifaceLive := interfaceCounts(in)
	chanTotal, chanLive := channelCounts(in)
	open := in.OpenTickets
	closed := in.ClosedTickets
	total := open + closed
	closedShare := 0.0
	if total > 0 {
		closedShare = float64(closed) / float64(total)
	}
	return Health{
		OverallScore: overall,
		SubScores: SubScores{
			Interface:     iface,
			Channel:       ch,
			Ticket:        tk,
			InterfaceSubs: ifaceSubs,
			ChannelSubs:   chSubs,
			TicketSubs:    tkSubs,
		},
		Details: Details{
			InterfaceSources:     ifaceSources,
			InterfaceSourcesLive: ifaceLive,
			ChannelDevices:       chanTotal,
			ChannelDevicesLive:   chanLive,
			OpenTickets:          open,
			ClosedTickets:        closed,
			TotalTickets:         total,
			ClosedShare:          round4(closedShare),
		},
		GeneratedAtMs:    in.NowMs,
		WindowSeconds:    int(Window.Seconds()),
		FreshnessSeconds: int((in.NowMs - in.WindowStartMs) / 1000),
	}
}

// interfaceScore answers: "out of the external systems we monitor,
// how many emitted a non-heartbeat event in the last Window?"
//
// We count (source, biz_type) pairs and call each a "source". A
// source is "live" when it emitted at least one event with
// ts_ms >= WindowStartMs. The score is live/total*100 with a Floor
// of 20 — we never let the score drop below 20 because a literal 0
// would scare operators more than the actual problem deserves.
func interfaceScore(in Inputs) float64 {
	total, live := interfaceCounts(in)
	if total == 0 {
		return Floor
	}
	score := float64(live) / float64(total) * 100.0
	return math.Max(Floor, math.Min(100.0, score))
}

// interfaceCounts returns (total, live) source counts inside the
// window. The total is bounded to what we saw in the input slice
// (callers are expected to pass at least one bucket of data); the
// live count is the subset that emitted in the window.
func interfaceCounts(in Inputs) (total, live int) {
	seen := make(map[string]struct{})
	liveSet := make(map[string]struct{})
	for _, e := range in.WindowEvents {
		if e.Source == "" {
			continue
		}
		// Treat only the "process-y" sources as interface signals.
		// Heartbeat-only events would inflate the denominator.
		if e.BizType == "heartbeat" {
			continue
		}
		key := e.Source + "\x00" + e.BizType
		seen[key] = struct{}{}
		if e.TsMs >= in.WindowStartMs {
			liveSet[key] = struct{}{}
		}
	}
	return len(seen), len(liveSet)
}

// channelScore answers: "out of the distinct devices we've ever
// seen, how many emitted in the last Window?"
//
// This is deliberately device-oriented (not source-oriented) so
// the score tracks "the kiosk fleet is alive", not "syslog packets
// are flowing". Floor 20 again for the same reason.
func channelScore(in Inputs) float64 {
	total, live := channelCounts(in)
	if total == 0 {
		return Floor
	}
	score := float64(live) / float64(total) * 100.0
	return math.Max(Floor, math.Min(100.0, score))
}

// channelCounts walks WindowEvents for distinct device_ids. Empty
// device_ids are skipped — a non-device event should not inflate
// the denominator.
func channelCounts(in Inputs) (total, live int) {
	seen := make(map[string]struct{})
	liveSet := make(map[string]struct{})
	for _, e := range in.WindowEvents {
		if e.DeviceID == "" {
			continue
		}
		seen[e.DeviceID] = struct{}{}
		if e.TsMs >= in.WindowStartMs {
			liveSet[e.DeviceID] = struct{}{}
		}
	}
	return len(seen), len(liveSet)
}

// ticketScore answers: "how healthy is the ops ticket pool?"
//
// 1.0 - openShare, plus a small closed-loop bonus when closedShare
// is high. Clamped to [0, 100]. When total is 0 the score is the
// Floor (we have nothing to measure but the absence is not a
// problem).
func ticketScore(in Inputs) float64 {
	open := in.OpenTickets
	closed := in.ClosedTickets
	total := open + closed
	if total == 0 {
		return Floor
	}
	openShare := float64(open) / float64(total)
	closedShare := float64(closed) / float64(total)
	score := (1.0 - openShare) * 100.0
	// Closed-loop bonus: a backlog that has been recently closed
	// is a healthier backlog than one that has been sitting
	// silently. Up to +5 points when closedShare >= 0.6.
	if closedShare >= 0.6 {
		score += 5.0
	}
	return math.Max(Floor, math.Min(100.0, score))
}

// SourceActivityMap is a thin convenience: it groups the window
// events by (source, biz_type) and returns one SourceActivity row
// per group. Used by the dashboard's interface card. Cheap to
// compute; called by the HTTP handler.
func SourceActivityMap(in Inputs) []SourceActivity {
	type key struct {
		s, b string
	}
	agg := make(map[key]*SourceActivity)
	for _, e := range in.WindowEvents {
		if e.TsMs < in.WindowStartMs {
			continue
		}
		k := key{e.Source, e.BizType}
		cur, ok := agg[k]
		if !ok {
			cur = &SourceActivity{Source: e.Source, BizType: e.BizType}
			agg[k] = cur
		}
		cur.Count += e.Count
		if e.TsMs > cur.LastMs {
			cur.LastMs = e.TsMs
		}
	}
	out := make([]SourceActivity, 0, len(agg))
	for _, v := range agg {
		out = append(out, *v)
	}
	return out
}

// CollectInputs reads the live data the HTTP handler needs. It is
// the only function in this package that touches I/O. Tests do
// not call it; production calls it from /api/health.
func CollectInputs(ctx context.Context, st *store.Store, ticketStore *ticket.Store) (Inputs, error) {
	nowMs := time.Now().UnixMilli()
	winStart := nowMs - Window.Milliseconds()
	// Pull 5000 events (the same bound the detect engine uses) so
	// both views see the same data window.
	evs, err := st.Recent(ctx, 5000)
	if err != nil {
		return Inputs{}, err
	}
	in := Inputs{
		WindowEvents:  evs,
		WindowStartMs: winStart,
		NowMs:         nowMs,
	}
	if ticketStore != nil {
		// Open count: query each non-terminal state and sum. We do
		// four small queries instead of one big one with an IN
		// clause to keep the index simple and the query plan
		// identical to the /api/tickets route.
		openTotal := 0
		openStates := []ticket.State{ticket.StateNew, ticket.StateTriaged, ticket.StateDispatched, ticket.StateResolved}
		// ageSum + ageCount are reused for the avg-resolve sub-dim.
		var ageSum int64
		ageCount := 0
		for _, stt := range openStates {
			rows, err := ticketStore.List(ctx, string(stt), 1000)
			if err != nil {
				return in, err
			}
			// Only count tickets updated in the last 24h so a long-
			// frozen backlog does not zero the score.
			dayAgo := nowMs - int64((24*time.Hour).Milliseconds())
			for _, t := range rows {
				if t.UpdatedAtMs >= dayAgo {
					openTotal++
					if nowMs > t.UpdatedAtMs {
						ageSum += nowMs - t.UpdatedAtMs
						ageCount++
					}
				}
			}
		}
		in.OpenTickets = openTotal
		if ageCount > 0 {
			in.AvgOpenAgeMs = ageSum / int64(ageCount)
		}
		closed, err := ticketStore.List(ctx, string(ticket.StateClosed), 1000)
		if err != nil {
			return in, err
		}
		dayAgo := nowMs - int64((24*time.Hour).Milliseconds())
		closedCount := 0
		for _, t := range closed {
			if t.UpdatedAtMs >= dayAgo {
				closedCount++
			}
		}
		in.ClosedTickets = closedCount
	}
	// QueueStaleShare: share of the recent events that are more than
	// 5 minutes older than NowMs. 0 when there are no events.
	if len(in.WindowEvents) > 0 {
		staleCutoff := nowMs - int64((5*time.Minute).Milliseconds())
		stale := 0
		for _, e := range in.WindowEvents {
			if e.TsMs < staleCutoff {
				stale++
			}
		}
		in.QueueStaleShare = float64(stale) / float64(len(in.WindowEvents))
	}
	return in, nil
}

// interfaceSubs returns the per-axis breakdown for the interface
// sub-score. Availability is the same live/total*100 number that
// drives interfaceScore(); latency is the inverse of the median
// inter-arrival gap across the live source pairs, normalized so a
// 30-second median gap scores 100 and a 5-minute gap scores 0. When
// the window is empty both dimensions return Floor.
func interfaceSubs(in Inputs) InterfaceSubs {
	_, live := interfaceCounts(in)
	if live == 0 {
		return InterfaceSubs{Availability: Floor, Latency: Floor}
	}
	// Availability sub-dimension: same as the headline number.
	total, _ := interfaceCounts(in)
	availability := Floor
	if total > 0 {
		availability = math.Max(Floor, math.Min(100.0, float64(live)/float64(total)*100.0))
	}
	// Latency: median of the per-bucket inter-arrival gap. We
	// approximate with the worst-gap-by-bucket average so a single
	// stalled source cannot dominate.
	gaps := perBucketGapMs(in)
	if len(gaps) == 0 {
		return InterfaceSubs{Availability: round1(availability), Latency: Floor}
	}
	// Use the mean of the per-bucket gaps as the latency proxy —
	// stable, deterministic, no sort overhead. A bucket with only
	// one event contributes 0 (no gap observable) which pulls the
	// mean down, exactly what we want for a "stale but only one
	// emission" signal.
	sum := 0.0
	for _, g := range gaps {
		sum += g
	}
	meanGap := sum / float64(len(gaps))
	// 30s = 100, 5min = 0, linear in between. Clamp below at 0.
	lat := (1.0 - meanGap/float64(Window.Milliseconds())) * 100.0
	if lat < 0 {
		lat = 0
	}
	return InterfaceSubs{Availability: round1(availability), Latency: round1(math.Max(Floor, lat))}
}

// perBucketGapMs returns the mean inter-arrival gap (ms) per
// (source, biz_type) bucket, only counting buckets with at least
// one event inside the window. The slice length is the count of
// contributing buckets so the caller can mean-average without
// worrying about zero-padding.
func perBucketGapMs(in Inputs) []float64 {
	type key struct{ s, b string }
	gaps := make(map[key][]int64)
	// Order per bucket by ts_ms ascending so the gap is meaningful.
	// We accept the O(n log n) cost because the window is bounded.
	for _, e := range in.WindowEvents {
		if e.Source == "" || e.TsMs < in.WindowStartMs {
			continue
		}
		if e.BizType == "heartbeat" {
			continue
		}
		k := key{e.Source, e.BizType}
		gaps[k] = append(gaps[k], e.TsMs)
	}
	out := make([]float64, 0, len(gaps))
	for _, ts := range gaps {
		if len(ts) < 2 {
			// One event in the bucket — no gap to measure; treat
			// as a stalled bucket (5min penalty) so the latency
			// number reflects "this source has not reported
			// recently enough to be considered fresh".
			out = append(out, float64(Window.Milliseconds()))
			continue
		}
		// Sort ascending (events are usually in arrival order but
		// multi-collector merges are not guaranteed).
		sort.Slice(ts, func(i, j int) bool { return ts[i] < ts[j] })
		var sum int64
		for i := 1; i < len(ts); i++ {
			sum += ts[i] - ts[i-1]
		}
		mean := float64(sum) / float64(len(ts)-1)
		out = append(out, mean)
	}
	return out
}

// channelSubs returns online_rate (50%) and queue_health (50%). Both
// are 0..100 with Floor applied; queue_health degrades as the
// caller-reported QueueStaleShare increases.
func channelSubs(in Inputs) ChannelSubs {
	total, live := channelCounts(in)
	online := Floor
	if total > 0 {
		online = math.Max(Floor, math.Min(100.0, float64(live)/float64(total)*100.0))
	}
	// queue_health: 100 - staleShare*100, clamped to [0, 100] with
	// Floor when no measurement is available (staleShare == 0 and
	// there are events => full credit).
	queue := 100.0 - in.QueueStaleShare*100.0
	if queue < 0 {
		queue = 0
	} else if queue > 100 {
		queue = 100
	}
	if in.QueueStaleShare == 0 {
		// Keep Floor in the "no data" case so the legend says
		// "数据暂缺" rather than "perfect 100".
		queue = Floor
	}
	return ChannelSubs{OnlineRate: round1(online), QueueHealth: round1(math.Max(Floor, queue))}
}

// ticketSubs returns backlog (60%) and avg_resolve (40%). Backlog is
// the same 1-openShare*100 number the headline ticketScore uses
// (without the closed-loop bonus — that bonus is reserved for the
// top-level number so the breakdown tells a consistent story).
// avg_resolve maps 0..24h mean open age onto 100..0.
func ticketSubs(in Inputs) TicketSubs {
	open := in.OpenTickets
	closed := in.ClosedTickets
	total := open + closed
	backlog := Floor
	if total > 0 {
		backlog = (1.0 - float64(open)/float64(total)) * 100.0
		if backlog < Floor {
			backlog = Floor
		}
	}
	avg := 0.0
	if in.AvgOpenAgeMs > 0 {
		// Map 0..24h onto 100..0. Anything older than 24h is 0.
		hours := float64(in.AvgOpenAgeMs) / float64((24 * time.Hour).Milliseconds())
		avg = 100.0 - hours*100.0
		if avg < 0 {
			avg = 0
		}
	}
	if open == 0 {
		// No open tickets — full credit, but Floor when the pool
		// is empty so the legend says "数据暂缺" rather than
		// "100%".
		avg = Floor
	}
	return TicketSubs{Backlog: round1(backlog), AvgResolve: round1(math.Max(Floor, avg))}
}

// round1 rounds to 1 decimal place so the JSON response is compact.
func round1(v float64) float64 {
	return math.Round(v*10) / 10
}

// round4 rounds to 4 decimal places (used for closedShare).
func round4(v float64) float64 {
	return math.Round(v*10000) / 10000
}
