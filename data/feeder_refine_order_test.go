package data

import (
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
)

// replayRefineOrder feeds 1m bars through a feeder with states [1m, 5m] and returns the timeframes of the callbacks
// that fire at the end of the second 5m bar, in order.
func replayRefineOrder(t *testing.T, match map[string]bool) []string {
	t.Helper()
	exs := &orm.Instrument{ID: 7, Scope: "runtime", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	state := core.NewStateWith(core.WithMode(core.ModeBacktest))
	for tf, on := range match {
		state.SetOrderMatchEnabled(tf, on)
	}
	symbols := catalog.NewCatalogForVenue("runtime")
	symbols.Cache(exs)
	deps := &RuntimeDeps{Env: &rtenv.Env{Core: state, Symbols: symbols}}
	const minMS = int64(60_000)
	start := int64(1_700_000_000_000) / (5 * minMS) * (5 * minMS)
	endOf5m := start + 10*minMS
	var got []string
	feeder := &SeriesFeeder{Feeder: Feeder{
		Instrument: exs, Deps: deps,
		States: []*pipeline.BarAssembler{{TimeFrame: "1m", TFSecs: 60}, {TimeFrame: "5m", TFSecs: 300}},
		TfBars: make(map[string][]*orm.DataSeries),
		CallBack: func(evt *orm.DataSeries) {
			if evt.EndMS == endOf5m {
				got = append(got, evt.TimeFrame)
			}
		},
	}}
	for i := 0; i < 10; i++ {
		px := 100 + float64(i)
		row := &orm.DataSeries{
			Source: orm.SeriesSourceKline, Sid: exs.ID, TimeMS: start + int64(i)*minMS, EndMS: start + int64(i+1)*minMS,
			TimeFrame: "1m", Closed: true, Ins: exs,
			Values: map[string]any{"open": px, "high": px + 1, "low": px - 1, "close": px, "volume": 1.0, "quote": px, "buy_volume": 0.5, "trade_num": int64(1)},
		}
		if _, err := feeder.OnNewData(minMS, []*orm.DataSeries{row}); err != nil {
			t.Fatal(err)
		}
	}
	return got
}

// With orders matched on the refine timeframe only, the refine bar that completes a strategy bar is matched before
// the strategy's callback of that bar (so an order of StopBars=1 has expired or filled when the strategy looks);
// otherwise the coarse bar goes first as before.
func TestRefineBarFiresBeforeCoarseCallback(t *testing.T) {
	if got := replayRefineOrder(t, map[string]bool{"1m": true}); len(got) != 2 || got[0] != "1m" || got[1] != "5m" {
		t.Fatalf("refine match only: got %v, want [1m 5m]", got)
	}
	if got := replayRefineOrder(t, map[string]bool{"1m": true, "5m": true}); len(got) != 2 || got[0] != "5m" {
		t.Fatalf("both matched: got %v, want 5m first", got)
	}
	if got := replayRefineOrder(t, nil); len(got) != 2 || got[0] != "5m" {
		t.Fatalf("no matching: got %v, want 5m first", got)
	}
}
