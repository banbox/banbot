package orders

import (
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/internal/botstatus"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
)

// A stop crossed while no bar arrived in time is reported with the window and its range; one not crossed, or a bar
// in time, says nothing.
func TestStopsUnwatchedAreReported(t *testing.T) {
	t.Cleanup(func() { botstatus.Clear(botstatus.StopsUnwatched, "BTC/USDT") })
	now := time.Now().UnixMilli()
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 9, Symbol: "BTC/USDT"}, Enter: &ormo.ExOrder{Filled: 2}, Exit: &ormo.ExOrder{Filled: 0.5},
		Info: map[string]interface{}{ormo.OdInfoStopLoss: &ormo.TriggerState{ExitTrigger: &ormo.ExitTrigger{Price: 48296}}}}
	m := &TSOrderMgr{}
	bar := func(endMS int64, low, high float64) *orm.DataSeries {
		return &orm.DataSeries{Source: orm.SeriesSourceKline, Ins: &orm.Instrument{Symbol: "BTC/USDT"}, TimeMS: endMS - 60_000, EndMS: endMS, TimeFrame: "1m", Closed: true,
			Values: map[string]any{"low": low, "high": high}}
	}
	open := func() string {
		var out []string
		for _, c := range botstatus.Conditions() {
			if c.Code == botstatus.StopsUnwatched && c.ResolvedMS == 0 {
				out = append(out, c.Message)
			}
		}
		return strings.Join(out, "\n")
	}
	m.stopsUnwatched([]*ormo.InOutOrder{od}, bar(now-600_000, 48400, 48500), now) // late, not crossed
	m.stopsUnwatched([]*ormo.InOutOrder{od}, bar(now, 48000, 48500), now)         // in time
	if got := open(); got != "" {
		t.Fatal(got)
	}
	m.stopsUnwatched([]*ormo.InOutOrder{od}, bar(now-540_000, 48281, 48350), now)
	if got := open(); !strings.Contains(got, "the stop at 48296 was crossed") || !strings.Contains(got, "48281 to 48350") {
		t.Fatalf("condition %q", got)
	}
	for _, c := range botstatus.Conditions() {
		if c.Code != botstatus.StopsUnwatched || c.ResolvedMS != 0 {
			continue
		}
		p := c.Params
		if p["symbol"] != "BTC/USDT" || p["stop_price"] != 48296.0 || p["low"] != 48281.0 || p["high"] != 48350.0 || p["crossed"] != true ||
			p["side"] != "long" || p["size"] != 1.5 || p["order_id"] != "9" || p["from_ms"] != now-600_000 || p["to_ms"] != now-540_000 {
			t.Fatalf("params %v", p)
		}
	}
}
