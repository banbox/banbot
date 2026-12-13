package data

import (
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/series"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

// A 2-for-1 split at t=1500: under pre the bars before it are halved (volume doubled) once the feeder is anchored
// behind it.
func testSplitAdjust(mode int, anchorMS int64) FeederAdjust {
	a := FeederAdjust{Mode: mode, AppliedMS: math.MinInt64,
		Line: orm.NewFactorLine(7, []orm.AdjPoint{{StartMS: 1500, Factor: 2, Share: 2}})}
	a.setAnchor(anchorMS)
	return a
}

func TestFeederAdjustKeepsFieldsWithoutScalingRule(t *testing.T) {
	rows := []*orm.DataSeries{{
		Source:    "funding",
		Sid:       7,
		TimeMS:    1000,
		EndMS:     2000,
		TimeFrame: "1s",
		Closed:    true,
		Values:    map[string]any{"rate": 0.01},
	}}
	a := testSplitAdjust(core.AdjFront, 2000)
	got := a.Apply(rows)
	if len(got) != 1 || got[0].Values["rate"] != 0.01 || got[0].HasOHLCV() {
		t.Fatalf("fields without a scaling rule must keep their value: %+v", got)
	}
	if one := a.ApplyOne(rows[0]); one.Values["rate"] != 0.01 {
		t.Fatalf("applyOne changed a field without a scaling rule: %+v", one)
	}
}

func TestFeederAdjustAdjustsDataSeriesWithoutKlineConversion(t *testing.T) {
	rows := []*orm.DataSeries{{
		Source:    "custom_kline",
		Sid:       7,
		TimeMS:    1000,
		EndMS:     2000,
		TimeFrame: "1s",
		Closed:    true,
		IsWarmUp:  true,
		Values: map[string]any{
			"open":       1.0,
			"high":       2.0,
			"low":        0.5,
			"close":      1.5,
			"volume":     10.0,
			"quote":      99.0,
			"buy_volume": 4.0,
			"trade_num":  int64(3),
			"extra":      "keep",
		},
	}}
	a := testSplitAdjust(core.AdjFront, 2000)
	got := a.Apply(rows)
	if got[0] == rows[0] || got[0].Values["open"] != 0.5 || got[0].Values["volume"] != 20.0 || got[0].Values["buy_volume"] != 8.0 {
		t.Fatalf("expected adjusted cloned series: %+v", got[0])
	}
	if got[0].Source != "custom_kline" || got[0].Values["extra"] != "keep" || got[0].Values["quote"] != 99.0 ||
		got[0].Values["trade_num"] != int64(3) || !got[0].IsWarmUp || got[0].Adj == nil || got[0].Adj.CumFactor != 0.5 ||
		got[0].AdjFactor() != 0.5 {
		t.Fatalf("series metadata should be preserved: %+v", got[0])
	}
	if rows[0].Values["open"] != 1.0 || rows[0].Adj != nil {
		t.Fatalf("source row mutated: %+v", rows[0])
	}
}

func TestFeederAdjustReturnsRowsUntouchedWhenRatioIsOne(t *testing.T) {
	rows := []*orm.DataSeries{
		{Source: "custom_kline", TimeMS: 1000, Values: map[string]any{"close": 1.0}},
		{Source: "custom_kline", TimeMS: 1400, Values: map[string]any{"close": 2.0}},
	}
	for name, a := range map[string]FeederAdjust{
		"none":                testSplitAdjust(core.AdjNone, 2000),
		"anchor before split": testSplitAdjust(core.AdjFront, 1000),
		"no factors":          {Mode: core.AdjFront, AppliedMS: math.MinInt64},
	} {
		got := a.Apply(rows)
		if len(got) != 2 || got[0] != rows[0] || got[1] != rows[1] {
			t.Fatalf("%s: rows must be returned as they are", name)
		}
		if a.ApplyOne(rows[0]) != rows[0] {
			t.Fatalf("%s: applyOne must return the row", name)
		}
	}
}

func TestFeederAdjustAdjustsDataSeriesPerSegment(t *testing.T) {
	rows := []*orm.DataSeries{
		{Source: "custom_kline", TimeMS: 1000, Values: map[string]any{
			"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 10.0,
		}},
		{Source: "custom_kline", TimeMS: 2000, Values: map[string]any{
			"open": 2.0, "high": 3.0, "low": 1.5, "close": 2.5, "volume": 20.0,
		}},
	}
	a := testSplitAdjust(core.AdjFront, 2000)
	got := a.Apply(rows)
	if got[0] == rows[0] || got[0].Values["open"] != 0.5 || got[1] != rows[1] || got[1].Values["close"] != 2.5 {
		t.Fatalf("expected the bar before the split adjusted and the newest raw: %+v", got)
	}
	if got[0].Source != "custom_kline" || rows[0].Values["open"] != 1.0 {
		t.Fatalf("series should preserve metadata and leave source unchanged: got=%+v src=%+v", got[0], rows[0])
	}
	post := testSplitAdjust(core.AdjBehind, 2000)
	got = post.Apply(rows)
	if got[0] != rows[0] || got[1].Values["close"] != 5.0 || got[1].Values["volume"] != 10.0 {
		t.Fatalf("post: history is raw, bars after the split are scaled up: %+v", got)
	}
}

func TestLatestSeriesOHLCVOnlyChecksLastRow(t *testing.T) {
	rows := []*orm.DataSeries{
		{Source: "funding", Values: map[string]any{"rate": 1.0}},
		{Source: orm.SeriesSourceKline, Values: map[string]any{
			"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 10.0,
		}},
	}

	if !latestSeriesOHLCV(rows) {
		t.Fatalf("expected latest OHLCV row to be enough")
	}
}

func TestEnrichKlineFieldRowsPropagatesReaderFailures(t *testing.T) {
	exs := &orm.Instrument{ID: 7, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	row := &orm.DataSeries{
		TimeMS: 100, EndMS: 60_100,
		Values: map[string]any{"close": 3.0},
	}
	cases := []struct {
		name string
		err  *errs.Error
	}{
		{name: "connection", err: errs.NewMsg(core.ErrDbConnFail, "connection failed")},
		{name: "query", err: errs.NewMsg(core.ErrDbReadFail, "query failed")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			got, err := enrichKlineFieldRows(exs, "1m", []string{"close", "open_interest"}, []*orm.DataSeries{row},
				func(*orm.Instrument, string, []string, int64, int64) ([]*orm.DataSeries, *errs.Error) {
					called = true
					return nil, tc.err
				})
			if !called || err != tc.err || got != nil {
				t.Fatalf("reader failure = (called=%v, rows=%v, err=%v), want no rows and %v", called, got, err, tc.err)
			}
		})
	}
}

func TestEnrichKlineFieldRowsRejectsMissingTimestampRow(t *testing.T) {
	exs := &orm.Instrument{ID: 7, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	row := &orm.DataSeries{TimeMS: 100, EndMS: 60_100, Values: map[string]any{"close": 3.0}}
	got, err := enrichKlineFieldRows(exs, "1m", []string{"close", "open_interest"}, []*orm.DataSeries{row},
		func(*orm.Instrument, string, []string, int64, int64) ([]*orm.DataSeries, *errs.Error) {
			return []*orm.DataSeries{{TimeMS: 200, Values: map[string]any{"open_interest": 9.0}}}, nil
		})
	if got != nil || err == nil || err.Code != core.ErrDbReadFail || !strings.Contains(err.Short(), "time_ms=100") {
		t.Fatalf("missing timestamp result = (rows=%v, err=%v), want db read failure", got, err)
	}
}

func TestEnrichKlineFieldRowsPreservesExplicitNull(t *testing.T) {
	exs := &orm.Instrument{ID: 7, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	row := &orm.DataSeries{
		TimeMS: 100, EndMS: 60_100,
		Values: map[string]any{"close": 3.0, "open_interest": nil},
	}
	called := false
	got, err := enrichKlineFieldRows(exs, "1m", []string{"close", "open_interest"}, []*orm.DataSeries{row},
		func(*orm.Instrument, string, []string, int64, int64) ([]*orm.DataSeries, *errs.Error) {
			called = true
			return nil, nil
		})
	value, ok := got[0].Values["open_interest"]
	if err != nil || called || len(got) != 1 || got[0] != row || !ok || value != nil {
		t.Fatalf("explicit NULL enrichment = (rows=%v, err=%v, called=%v), want unchanged row with NULL", got, err, called)
	}
}

func TestMergeKlineFieldRowsPreservesExplicitNull(t *testing.T) {
	row := &orm.DataSeries{TimeMS: 100, Values: map[string]any{"open_interest": nil}}
	stored := &orm.DataSeries{TimeMS: 100, Values: map[string]any{"open_interest": 9.0}}
	got := MergeKlineFieldRows([]*orm.DataSeries{row}, map[int64]*orm.DataSeries{100: stored})
	value, ok := got[0].Values["open_interest"]
	if len(got) != 1 || got[0] == row || !ok || value != nil {
		t.Fatalf("merge overwrote explicit NULL: %v", got)
	}
}

func TestRuntimeKlineProjectionUsesOwnedStrategyState(t *testing.T) {
	const sid int32 = 88
	const tf = "1m"
	makeState := func(field string) *engine.State {
		state := engine.NewState()
		job := &strat.StratJob{
			Ins: &orm.Instrument{ID: sid, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
			Strat: &strat.TradeStrat{
				Handlers: strat.Handlers{
					OnDataSubs: func(*strat.StratJob) []*series.DataSub {
						return []*series.DataSub{{Source: orm.SeriesSourceKline, Ins: &orm.Instrument{ID: sid, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}, TimeFrame: tf, Fields: []string{field}}}
					},
				},
			},
		}
		state.SetInfoJobMap("default", series.DataSubKey(orm.SeriesSourceKline, sid, tf), job)
		return state
	}

	first := makeState("open_interest_a")
	second := makeState("open_interest_b")
	makeState("global_field")

	check := func(name string, state *engine.State, field string, value any) {
		t.Helper()
		var requested []string
		got, err := EnrichStoredKlineFieldsWithRuntimeDepsAndReader(&RuntimeDeps{
			Env:        &rtenv.Env{},
			Strategies: state},
			&orm.Instrument{ID: sid, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}, tf,
			[]*orm.DataSeries{{TimeMS: 100, EndMS: 60_100, Values: map[string]any{"close": 3.0}}},
			func(_ *orm.Instrument, _ string, fields []string, _, _ int64) ([]*orm.DataSeries, *errs.Error) {
				requested = append([]string(nil), fields...)
				return []*orm.DataSeries{{TimeMS: 100, Values: map[string]any{field: value}}}, nil
			})
		if err != nil || len(got) != 1 || got[0].Values[field] != value {
			t.Fatalf("%s projection result=(%v,%v), want %v", name, got, err, value)
		}
		if !slices.Contains(requested, field) || slices.Contains(requested, "global_field") {
			t.Fatalf("%s reader fields=%v, want owned %q without global field", name, requested, field)
		}
	}
	check("first", first, "open_interest_a", int64(7))
	check("second", second, "open_interest_b", nil)
}

func TestEnrichKlineFieldRowsMergesCompleteStoredRow(t *testing.T) {
	exs := &orm.Instrument{ID: 7, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	row := &orm.DataSeries{
		TimeMS: 100, EndMS: 60_100,
		Values: map[string]any{"close": 3.0},
	}
	got, err := enrichKlineFieldRows(exs, "1m", []string{"close", "open_interest"}, []*orm.DataSeries{row},
		func(gotExs *orm.Instrument, gotTF string, fields []string, startMS, endMS int64) ([]*orm.DataSeries, *errs.Error) {
			if gotExs != exs || gotTF != "1m" || startMS != 100 || endMS != 60_100 || len(fields) != 2 {
				t.Fatalf("reader args = (%v, %s, %v, %d, %d)", gotExs, gotTF, fields, startMS, endMS)
			}
			return []*orm.DataSeries{{TimeMS: 100, Values: map[string]any{"close": 2.0, "open_interest": 9.0}}}, nil
		})
	if err != nil || len(got) != 1 || got[0] == row || got[0].Values["close"] != 3.0 || got[0].Values["open_interest"] != 9.0 {
		t.Fatalf("complete stored merge = (rows=%v, err=%v), want cloned row with source close and stored extra", got, err)
	}
	if _, ok := row.Values["open_interest"]; ok {
		t.Fatalf("input row was mutated: %v", row.Values)
	}
}

func TestSeriesFeederBlocksCallbackOnKlineEnrichmentError(t *testing.T) {
	exs := &orm.Instrument{ID: 7, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	tf := "1m"
	called := 0
	feeder := &SeriesFeeder{Feeder: Feeder{
		Instrument: exs,
		Deps:       histSeriesTestDeps(),
		// The subscription requests a stored extension field the row lacks.
		SubscriptionFields: map[string][]string{tf: {"open_interest"}},
		States:             []*pipeline.BarAssembler{{TimeFrame: tf, TFSecs: 60}},
		TfBars:             make(map[string][]*orm.DataSeries),
		CallBack:           func(*orm.DataSeries) { called++ },
		ReadKlineFields: func(*orm.Instrument, string, []string, int64, int64) ([]*orm.DataSeries, *errs.Error) {
			return nil, errs.NewMsg(core.ErrDbReadFail, "extension query failed")
		},
	}}
	_, err := feeder.OnNewData(60_000, []*orm.DataSeries{{
		TimeMS: 100, EndMS: 60_100, Values: map[string]any{"close": 3.0},
	}})
	if err == nil || err.Code != core.ErrDbReadFail || called != 0 {
		t.Fatalf("feeder enrichment result = (err=%v, callbacks=%d), want read failure and no callback", err, called)
	}
}

func TestBuildAggSeriesWithSymbolStateDoesNotUseLegacySIDCatalog(t *testing.T) {
	state := catalog.NewCatalogForVenue("runtime")
	explicit := &orm.Instrument{ID: 7, Scope: "runtime", Kind: orm.KindSpot, Symbol: "RUNTIME/USDT", Base: "RUNTIME", Quote: "USDT"}
	state.Cache(explicit)
	rows := []*orm.DataSeries{{
		Sid: 7, TimeMS: 1_700_000_040_000, EndMS: 1_700_000_100_000,
		Source: orm.SeriesSourceKline, TimeFrame: "1m", Closed: true,
		Values: map[string]any{"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 1.0},
	}}

	got, _, aggErr := buildAggSeriesWithSymbolState(state, nil, "1m", rows, 60_000, 0, nil, 60_000, false)
	if aggErr != nil {
		t.Fatal(aggErr)
	}
	if len(got) != 1 || got[0].Ins == nil || got[0].Ins.ID != explicit.ID ||
		got[0].Ins.Symbol != explicit.Symbol {
		t.Fatalf("aggregate symbol = %+v, want explicit runtime symbol %+v", got, explicit)
	}
}
