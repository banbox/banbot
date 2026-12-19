package data

import (
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
)

var tfSecs = map[string]int64{"1m": 60, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "4h": 14400}

// replayOrder feeds bars of the finest state's timeframe through a feeder holding the states tfs (finest first) up to
// the first moment every state closes together, and returns the timeframes of the callbacks that fire at that
// moment, in order. match is the order-match policy of the run, refine the timeframes marked as refine_tf ones.
func replayOrder(t *testing.T, tfs []string, match map[string]bool, refine ...string) []string {
	t.Helper()
	exs := &orm.Instrument{ID: 7, Scope: "runtime", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	state := core.NewStateWith(core.WithMode(core.ModeBacktest))
	for tf, on := range match {
		state.SetOrderMatchEnabled(tf, on)
	}
	for _, tf := range refine {
		state.MarkRefineTimeFrame(tf)
	}
	symbols := catalog.NewCatalogForVenue("runtime")
	symbols.Cache(exs)
	deps := &RuntimeDeps{Env: &rtenv.Env{Core: state, Symbols: symbols}}
	baseMS := tfSecs[tfs[0]] * 1000
	coarseMS := tfSecs[tfs[len(tfs)-1]] * 1000
	start := int64(1_700_000_000_000) / coarseMS * coarseMS
	end := start + coarseMS
	var states []*pipeline.BarAssembler
	for _, tf := range tfs {
		states = append(states, &pipeline.BarAssembler{TimeFrame: tf, TFSecs: int(tfSecs[tf])})
	}
	var got []string
	feeder := &SeriesFeeder{Feeder: Feeder{
		Instrument: exs, Deps: deps, States: states,
		TfBars: make(map[string][]*orm.DataSeries),
		CallBack: func(evt *orm.DataSeries) {
			if evt.EndMS == end {
				got = append(got, evt.TimeFrame)
			}
		},
	}}
	for i := int64(0); start+i*baseMS < end; i++ {
		px := 100 + float64(i%50)
		row := &orm.DataSeries{
			Source: orm.SeriesSourceKline, Sid: exs.ID, TimeMS: start + i*baseMS, EndMS: start + (i+1)*baseMS,
			TimeFrame: tfs[0], Closed: true, Ins: exs,
			Values: map[string]any{"open": px, "high": px + 1, "low": px - 1, "close": px, "volume": 1.0, "quote": px, "buy_volume": 0.5, "trade_num": int64(1)},
		}
		if _, err := feeder.OnNewData(baseMS, []*orm.DataSeries{row}); err != nil {
			t.Fatal(err)
		}
	}
	return got
}

// The order of the callbacks of timeframes that close together: the coarsest first (the Info/Ref timeframes before
// the strategy's own, as before refine_tf existed), except that with orders matched on a refine sub-timeframe only,
// the refine bar that completes the strategy bar goes first, so its fills and StopBars expiry are done when the
// strategy callback runs.
func TestCallbackOrderOfCoincidingBars(t *testing.T) {
	cases := []struct {
		name   string
		tfs    []string
		match  map[string]bool
		refine []string
		want   []string
	}{
		{"refine 1m under 5m", []string{"1m", "5m"}, map[string]bool{"1m": true}, []string{"1m"}, []string{"1m", "5m"}},
		{"refine 1m under 5m and 30m info", []string{"1m", "5m", "30m"}, map[string]bool{"1m": true}, []string{"1m"}, []string{"1m", "30m", "5m"}},
		{"refine matched with the coarse one too", []string{"1m", "5m"}, map[string]bool{"1m": true, "5m": true}, []string{"1m"}, []string{"5m", "1m"}},
		{"no refine, main 5m + Ref 30m (info first)", []string{"5m", "30m"}, map[string]bool{"5m": true}, nil, []string{"30m", "5m"}},
		{"no refine, main 1m + Ref 5m", []string{"1m", "5m"}, map[string]bool{"1m": true}, nil, []string{"5m", "1m"}},
		{"no refine, main 5m + 15m/1h/4h info (coarse to fine)", []string{"5m", "15m", "1h", "4h"}, map[string]bool{"5m": true}, nil, []string{"4h", "1h", "15m", "5m"}},
		{"refine with several info timeframes", []string{"1m", "5m", "15m", "1h"}, map[string]bool{"1m": true}, []string{"1m"}, []string{"1m", "1h", "15m", "5m"}},
		{"no order matching", []string{"1m", "5m"}, nil, nil, []string{"5m", "1m"}},
		{"single timeframe", []string{"5m"}, map[string]bool{"5m": true}, nil, []string{"5m"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := replayOrder(t, c.tfs, c.match, c.refine...)
			if len(got) != len(c.want) {
				t.Fatalf("got %v, want %v", got, c.want)
			}
			for i := range got {
				if got[i] != c.want[i] {
					t.Fatalf("got %v, want %v", got, c.want)
				}
			}
		})
	}
}
