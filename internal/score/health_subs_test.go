// Package score — health_subs_test.go: in-package unit tests for
// the sub-dimension helpers. The integration tests in
// tests/score_t27_test.go run the full Compute path; these unit
// tests focus on the per-axis helpers and the headline/sub-dim
// invariant (sub-dim Availability must equal headline interface
// score on identical input).
package score

import (
	"math"
	"testing"
	"time"

	"his-ops-observatory/internal/store"
)

// TestSubDimUnit_InterfaceSubs_MatchesHeadline asserts the
// sub-dim Availability number is the same formula as the
// headline interfaceScore. Diverging these would break the
// dashboard's mental model.
func TestSubDimUnit_InterfaceSubs_MatchesHeadline(t *testing.T) {
	win := int64(time.Now().UnixMilli()) - int64((5*time.Minute).Milliseconds())
	old := win - int64((10*time.Minute).Milliseconds())
	in := Inputs{
		WindowEvents: []store.Event{
			{Source: "his-sql", BizType: "register", TsMs: win + 1000},
			{Source: "his-sql", BizType: "pay", TsMs: win + 2000},
			{Source: "syslog", BizType: "register", DeviceID: "d1", TsMs: old},
			{Source: "syslog", BizType: "dispense", DeviceID: "d2", TsMs: old},
		},
		WindowStartMs: win,
	}
	subs := interfaceSubs(in)
	headline := interfaceScore(in)
	if math.Abs(subs.Availability-headline) > 0.1 {
		t.Fatalf("availability sub-dim %.2f must match headline %.2f", subs.Availability, headline)
	}
}

// TestSubDimUnit_InterfaceSubs_EmptyWindow returns Floor on both
// sub-dims when nothing is in the window.
func TestSubDimUnit_InterfaceSubs_EmptyWindow(t *testing.T) {
	in := Inputs{WindowEvents: nil, WindowStartMs: 0}
	subs := interfaceSubs(in)
	if subs.Availability != Floor {
		t.Fatalf("empty window want availability Floor %.0f got %.2f", Floor, subs.Availability)
	}
	if subs.Latency != Floor {
		t.Fatalf("empty window want latency Floor %.0f got %.2f", Floor, subs.Latency)
	}
}

// TestSubDimUnit_ChannelSubs_NoEvents returns Floor for both
// sub-dims when no devices have ever reported.
func TestSubDimUnit_ChannelSubs_NoEvents(t *testing.T) {
	subs := channelSubs(Inputs{})
	if subs.OnlineRate != Floor {
		t.Fatalf("no events want online_rate Floor got %.2f", subs.OnlineRate)
	}
	// queue_health with no QueueStaleShare: Floor (legend "数据暂缺")
	if subs.QueueHealth != Floor {
		t.Fatalf("no events want queue_health Floor got %.2f", subs.QueueHealth)
	}
}

// TestSubDimUnit_ChannelSubs_StaleShare halves queue_health when
// the caller reports 50% stale share.
func TestSubDimUnit_ChannelSubs_StaleShare(t *testing.T) {
	subs := channelSubs(Inputs{QueueStaleShare: 0.5})
	if math.Abs(subs.QueueHealth-50.0) > 0.1 {
		t.Fatalf("stale 0.5 want queue_health 50 got %.2f", subs.QueueHealth)
	}
}

// TestSubDimUnit_TicketSubs_EmptyPool returns Floor (0..100 with
// no measurement) for both sub-dims.
func TestSubDimUnit_TicketSubs_EmptyPool(t *testing.T) {
	subs := ticketSubs(Inputs{})
	if subs.Backlog != Floor {
		t.Fatalf("empty pool want backlog Floor got %.2f", subs.Backlog)
	}
}

// TestSubDimUnit_TicketSubs_Overload sets the open pool to
// 9-and-1, asserting backlog is at the Floor (the raw 10%
// closed-share number is below Floor so the legend shows the
// floor rather than a misleading 10).
func TestSubDimUnit_TicketSubs_Overload(t *testing.T) {
	subs := ticketSubs(Inputs{OpenTickets: 9, ClosedTickets: 1})
	if math.Abs(subs.Backlog-20.0) > 0.1 {
		t.Fatalf("9/10 open want backlog 20 (Floor clamp) got %.2f", subs.Backlog)
	}
}

// TestSubDimUnit_TicketSubs_AvgResolve maps 8h mean age onto
// 100 - 8/24*100 = 66.7 — only when there is at least one open
// ticket (otherwise the function returns Floor to indicate
// "no data").
func TestSubDimUnit_TicketSubs_AvgResolve(t *testing.T) {
	subs := ticketSubs(Inputs{
		OpenTickets:   5,
		AvgOpenAgeMs: int64(8*time.Hour / time.Millisecond),
	})
	if math.Abs(subs.AvgResolve-66.7) > 0.2 {
		t.Fatalf("8h mean age want avg_resolve 66.7 got %.2f", subs.AvgResolve)
	}
}
