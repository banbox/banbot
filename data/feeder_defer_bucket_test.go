package data

import (
	"fmt"
	"math/rand"
	"reflect"
	"testing"

	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
)

type deferBucketEvent struct {
	TimeFrame string
	TimeMS    int64
	EndMS     int64
	IsWarmUp  bool
	Values    map[string]any
}

// replayDeferBucket feeds hourly bars through a feeder with states [1h, tf] and
// records every callback in order.
func replayDeferBucket(t *testing.T, tf string, tfSecs int, extra bool, enabled bool, bars int, skip func(i int) bool) ([]deferBucketEvent, int) {
	t.Helper()
	exs := &orm.Instrument{ID: 7, Scope: "runtime", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	state := core.NewStateWith(core.WithMode(core.ModeBacktest))
	symbols := catalog.NewCatalogForVenue("runtime")
	symbols.Cache(exs)
	deps := &RuntimeDeps{
		Env: &rtenv.Env{Core: state, Symbols: symbols},
	}
	var got []deferBucketEvent
	feeder := &SeriesFeeder{Feeder: Feeder{
		Instrument: exs,
		Deps:       deps,
		States: []*pipeline.BarAssembler{
			{TimeFrame: "1h", TFSecs: 3600},
			{TimeFrame: tf, TFSecs: tfSecs},
		},
		TfBars: make(map[string][]*orm.DataSeries),
		CallBack: func(evt *orm.DataSeries) {
			values := make(map[string]any, len(evt.Values))
			for k, v := range evt.Values {
				values[k] = v
			}
			got = append(got, deferBucketEvent{evt.TimeFrame, evt.TimeMS, evt.EndMS, evt.IsWarmUp, values})
		},
	}}
	feeder.FeedMode().Policy.BatchSynthesis = enabled
	rng := rand.New(rand.NewSource(7))
	const hourMS = int64(3600_000)
	start := int64(1_700_000_000_000) / hourMS * hourMS
	price := 100.0
	maxPend := 0
	for i := 0; i < bars; i++ {
		if skip != nil && skip(i) {
			continue
		}
		open := price
		price += rng.Float64()*4 - 2
		vol := rng.Float64() * 10
		if i%11 == 3 {
			vol = 0
		}
		values := map[string]any{
			"open": open, "high": max(open, price) + 1, "low": min(open, price) - 1, "close": price,
			"volume": vol, "quote": vol * price, "buy_volume": vol / 2, "trade_num": int64(rng.Intn(50)),
		}
		if extra {
			values["oi"] = rng.Float64() * 1000
		}
		row := &orm.DataSeries{
			Source: orm.SeriesSourceKline, Sid: exs.ID, TimeMS: start + int64(i)*hourMS, EndMS: start + int64(i+1)*hourMS,
			TimeFrame: "1h", Closed: true, Values: values, Ins: exs,
		}
		if _, err := feeder.OnNewData(hourMS, []*orm.DataSeries{row}); err != nil {
			t.Fatalf("bar %d: %v", i, err)
		}
		maxPend = max(maxPend, feeder.States[1].Pending())
	}
	return got, maxPend
}

func TestDeferOpenBucketMatchesPerBarAggregation(t *testing.T) {
	for _, tc := range []struct {
		tf    string
		secs  int
		extra bool
	}{{"4h", 14400, false}, {"1d", 86400, false}, {"3d", 259200, false}, {"1d", 86400, true}, {"8h", 28800, true}} {
		t.Run(fmt.Sprintf("%s/extra=%v", tc.tf, tc.extra), func(t *testing.T) {
			want, wantPend := replayDeferBucket(t, tc.tf, tc.secs, tc.extra, false, 24*14+5, nil)
			got, gotPend := replayDeferBucket(t, tc.tf, tc.secs, tc.extra, true, 24*14+5, nil)
			if wantPend != 0 || gotPend == 0 {
				t.Fatalf("deferral engaged: reference=%d, deferred=%d bars", wantPend, gotPend)
			}
			if len(want) == 0 {
				t.Fatal("reference replay produced no callbacks")
			}
			if !reflect.DeepEqual(got, want) {
				for i := 0; i < min(len(got), len(want)); i++ {
					if !reflect.DeepEqual(got[i], want[i]) {
						t.Fatalf("callback %d differs:\n got %+v\nwant %+v", i, got[i], want[i])
					}
				}
				t.Fatalf("callback count %d, want %d", len(got), len(want))
			}
		})
	}
}
