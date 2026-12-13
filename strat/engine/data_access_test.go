package engine

import (
	"fmt"
	"testing"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/series"
)

func TestNewDataSubDerivesIdentity(t *testing.T) {
	info := orm.NewSeriesInfo("macro", "1d", nil)
	sub := strat.NewDataSub(info)
	if sub == nil || sub.Source != "macro" || sub.TimeFrame != "1d" {
		t.Fatalf("unexpected sub: %#v", sub)
	}
	sub.Fields = []string{"value"}
	sub.SeriesFields = []string{"value"}
	sub.WarmupNum = 3
	if got := strat.NewDataSub(nil); got != nil {
		t.Fatalf("NewDataSub(nil) = %#v", got)
	}
	// Source identity comes from the definition, never a physical-table guess.
	extension := series.NewKLineSeriesInfo("open_interest", "1h", nil)
	if got := strat.NewDataSub(extension); got.Source != "open_interest" {
		t.Fatalf("unexpected implicit source rewriting: %+v", got)
	}
}

func TestStratJobDataUsesCanonicalIdentityAndPreservesValues(t *testing.T) {
	canonical := &orm.Instrument{ID: 7, Scope: "x", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	job := &strat.StratJob{Ins: canonical, DataHub: strat.NewDataHub()}
	sub := &strat.DataSub{Source: "macro", TimeFrame: "1d"}
	job.DataHub.Set(&orm.DataSeries{Source: "macro", Sid: 7, TimeFrame: "1d", Values: map[string]any{"n": int64(9007199254740993), "nil": nil}})
	fields := job.Data(sub)
	if fields == nil || fields.Sid != 7 || fields.Source != "macro" {
		t.Fatalf("job.Data returned %#v", fields)
	}
	if v, ok := fields.RawValue("n"); !ok || v != int64(9007199254740993) {
		t.Fatalf("int64 value lost: %#v %v", v, ok)
	}
	if v, ok := fields.RawValue("nil"); !ok || v != nil {
		t.Fatalf("explicit nil lost: %#v %v", v, ok)
	}
	if got := job.Data(nil); got != nil {
		t.Fatalf("job.Data(nil) = %#v", got)
	}
}

func TestStratJobDataIdentityIsolation(t *testing.T) {
	state := catalog.NewCatalogForVenue("binance")
	if err := state.SetInstruments([]*orm.Instrument{
		{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		{ID: 9, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"},
	}); err != nil {
		t.Fatal(err)
	}
	canonical := state.BySID(7)
	job := jobWith(&strat.StratJob{Ins: &orm.Instrument{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}, DataHub: strat.NewDataHub()}, strat.Runtime{Symbols: state})
	job.DataHub.Set(&orm.DataSeries{Source: "macro", Sid: 7, TimeFrame: "1d", Values: map[string]any{"v": 1}})
	job.DataHub.Set(&orm.DataSeries{Source: "macro", Sid: 9, TimeFrame: "1d", Values: map[string]any{"v": 2}})
	other := &orm.Instrument{ID: 8, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"}
	sameSIDDifferentName := &orm.Instrument{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"}
	sameNameDifferentSID := &orm.Instrument{ID: 8, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	cases := []struct {
		name string
		sub  *strat.DataSub
		want bool
	}{
		{"current", &strat.DataSub{Source: "macro", TimeFrame: "1d"}, true},
		{"explicit current", &strat.DataSub{Source: "macro", Ins: job.Ins, TimeFrame: "1d"}, true},
		{"subscribed other", &strat.DataSub{Source: "macro", Ins: state.BySID(9), TimeFrame: "1d"}, true},
		{"other sid", &strat.DataSub{Source: "macro", Ins: other, TimeFrame: "1d"}, false},
		{"same sid different symbol", &strat.DataSub{Source: "macro", Ins: sameSIDDifferentName, TimeFrame: "1d"}, false},
		{"same symbol different sid", &strat.DataSub{Source: "macro", Ins: sameNameDifferentSID, TimeFrame: "1d"}, false},
		{"other source", &strat.DataSub{Source: "flow", TimeFrame: "1d"}, false},
		{"other timeframe", &strat.DataSub{Source: "macro", TimeFrame: "1h"}, false},
		{"nil sub", nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if (job.Data(tc.sub) != nil) != tc.want {
				t.Fatalf("Data(%#v) presence mismatch", tc.sub)
			}
		})
	}
	if got := (&strat.StratJob{Ins: canonical, DataHub: nil}).Data(&strat.DataSub{Source: "macro", TimeFrame: "1d"}); got != nil {
		t.Fatal("nil hub returned data")
	}
	if got := (&strat.StratJob{DataHub: strat.NewDataHub()}).Data(&strat.DataSub{Source: "macro", TimeFrame: "1d"}); got != nil {
		t.Fatal("nil symbol returned data")
	}
	if got := (*strat.StratJob)(nil).Data(&strat.DataSub{Source: "macro", TimeFrame: "1d"}); got != nil {
		t.Fatal("nil job returned data")
	}
	otherJob := jobWith(&strat.StratJob{Ins: canonical, DataHub: strat.NewDataHub()}, strat.Runtime{Symbols: state})
	otherJob.DataHub.Set(&orm.DataSeries{Source: "macro", Sid: 7, TimeFrame: "1d", Values: map[string]any{"v": 99}})
	sub := &strat.DataSub{Source: "macro", TimeFrame: "1d"}
	if job.Data(sub).Raw("v") != 1 || otherJob.Data(sub).Raw("v") != 99 {
		t.Fatal("data leaked between jobs with identical subscription identities")
	}
}

func BenchmarkDataHubConsume(b *testing.B) {
	benchmarkDataHubConsume(b, false)
}

func BenchmarkDataHubConsumeCrossSymbol(b *testing.B) {
	benchmarkDataHubConsume(b, true)
}

func benchmarkDataHubConsume(b *testing.B, crossSymbol bool) {
	for _, width := range []int{8, 32} {
		b.Run(fmt.Sprintf("explicit-%d-fields", width), func(b *testing.B) {
			state := catalog.NewCatalogForVenue("binance")
			if err := state.SetInstruments([]*orm.Instrument{
				{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
				{ID: 8, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"},
			}); err != nil {
				b.Fatal(err)
			}
			values := map[string]any{"i": int64(9007199254740993), "s": "x", "b": true, "n": nil}
			for j := 4; j < width; j++ {
				values[fmt.Sprintf("f%d", j)] = float64(j)
			}
			for _, method := range []string{"Get", "Data"} {
				b.Run(method, func(b *testing.B) {
					job := jobWith(&strat.StratJob{Ins: state.BySID(7), DataHub: strat.NewDataHub()}, strat.Runtime{Symbols: state})
					sub := &strat.DataSub{Source: "macro", TimeFrame: "1d"}
					if crossSymbol {
						job.Ins = state.BySID(8)
						sub.Ins = state.BySID(7)
					}
					evt := &orm.DataSeries{Source: "macro", Sid: 7, TimeFrame: "1d", Values: values}
					read := func() *strat.DataFields { return job.DataHub.Get("1d", "macro", 7) }
					if method == "Data" {
						read = func() *strat.DataFields { return job.Data(sub) }
					}
					job.DataHub.Set(evt)
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						evt.TimeMS = int64(i+1) * 86400_000
						evt.EndMS = evt.TimeMS + 86400_000
						job.DataHub.Set(evt)
						if value, ok := read().RawValue("i"); !ok || value != int64(9007199254740993) {
							b.Fatal("raw value lost")
						}
					}
				})
			}
		})
	}
}

func BenchmarkDataAccessGet(b *testing.B) {
	job := &strat.StratJob{Ins: &orm.Instrument{ID: 7}, DataHub: strat.NewDataHub()}
	sub := &strat.DataSub{Source: "macro", TimeFrame: "1d", Ins: job.Ins}
	job.DataHub.Set(&orm.DataSeries{Source: sub.Source, Sid: 7, TimeFrame: sub.TimeFrame, Values: map[string]any{"v": int64(1)}})
	b.Run("Get", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = job.DataHub.Get(sub.TimeFrame, sub.Source, sub.Ins.ID)
		}
	})
	b.Run("Data", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = job.Data(sub)
		}
	})
}

func BenchmarkDataAccessExplicitRuntime(b *testing.B) {
	state := catalog.NewCatalogForVenue("binance")
	if err := state.SetInstruments([]*orm.Instrument{{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}}); err != nil {
		b.Fatal(err)
	}
	job := jobWith(&strat.StratJob{Ins: &orm.Instrument{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}, DataHub: strat.NewDataHub()}, strat.Runtime{Symbols: state})
	sub := &strat.DataSub{Source: "macro", TimeFrame: "1d"}
	job.DataHub.Set(&orm.DataSeries{Source: sub.Source, Sid: 7, TimeFrame: sub.TimeFrame, Values: map[string]any{"v": int64(1)}})
	b.Run("Get", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = job.DataHub.Get(sub.TimeFrame, sub.Source, job.Ins.ID)
		}
	})
	b.Run("Data", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = job.Data(sub)
		}
	})
}

func ExampleNewDataSub() {
	info := orm.NewSeriesInfo("macro", "1d", nil)
	sub := strat.NewDataSub(info)
	sub.Fields = []string{"value"}
	sub.SeriesFields = []string{"value"}
	sub.WarmupNum = 10
	strategy := &strat.TradeStrat{
		Handlers: strat.Handlers{
			OnDataSubs: func(*strat.StratJob) []*strat.DataSub { return []*strat.DataSub{sub} },
			OnData: func(job *strat.StratJob, _ *strat.DataEvent) {
				fmt.Println(job.Data(sub).Float64("value"))
			},
		},
	}
	job := &strat.StratJob{Strat: strategy, Ins: &orm.Instrument{ID: 1}, DataHub: strat.NewDataHub()}
	fields := Of(job).Eng().SetData(&orm.DataSeries{Source: "macro", Sid: 1, TimeFrame: "1d", Values: map[string]any{"value": 1.0}})
	strategy.OnData(job, &strat.DataEvent{DataFields: fields, Role: strat.DataRoleCustom, Symbol: job.Ins})
	// Output:
	// 1
}
