package data

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/strat/engine"
	"go.uber.org/zap"

	"github.com/banbox/banbot/data/pipeline"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	ta "github.com/banbox/banta"
)

func TestFeederHistoricalCoverageFiltersCallbacks(t *testing.T) {
	called := make([]int64, 0, 2)
	clock := btime.NewClockState(true, nil)
	feeder := &Feeder{
		Instrument: &orm.Instrument{Symbol: "BNB/USDT:USDT", Base: "BNB", Quote: "USDT", Settle: "USDT"},
		Deps: &RuntimeDeps{
			Env: &rtenv.Env{Clock: clock},
		},
		CallBack: func(evt *orm.DataSeries) { called = append(called, evt.TimeMS) },
		coverage: &config.HistoricalCoverageConfig{
			BaselineEndMS: 500,
			Bars: map[string]map[string][]config.HistoricalCoverageRange{
				"BNB/USDT:USDT": {"5m": {{StartMS: 100, StopMS: 200}}},
			},
		},
	}
	feeder.FireCallBacks("5m", 10, []*orm.DataSeries{
		{TimeMS: 100}, {TimeMS: 200}, {TimeMS: 500},
	})
	if len(called) != 2 || called[0] != 100 || called[1] != 500 {
		t.Fatalf("unexpected callbacks: %v", called)
	}
	if clock.TimeMS() != 510 {
		t.Fatalf("current time = %d, want 510", clock.TimeMS())
	}
}

func TestFeederBacktestWarmupBoundaryUsesBarEnd(t *testing.T) {
	const hourMS = int64(60 * 60 * 1000)
	startMS := int64(10 * hourMS)
	var got []*orm.DataSeries
	feeder := &Feeder{
		Instrument: &orm.Instrument{Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"},
		Deps:       histTestDeps(nil, &config.TimeTuple{StartMS: startMS}, 0),
		CallBack:   func(evt *orm.DataSeries) { got = append(got, evt) },
	}
	feeder.FireCallBacks("1h", hourMS, []*orm.DataSeries{
		{TimeMS: startMS - hourMS},
		{TimeMS: startMS},
	})

	if len(got) != 2 || !got[0].IsWarmUp || got[1].IsWarmUp {
		t.Fatalf("warmup flags at boundary and next bar = %+v, want [true false]", got)
	}
}

func TestBacktestReferenceFeederKeepsPrimaryClock(t *testing.T) {
	clock := btime.NewClockState(true, nil)
	const primaryTime = int64(10_000)
	clock.SetTimeMS(primaryTime)
	calls := 0
	// the runtime has one linear market: the spot instrument is outside its markets = reference data
	feeder := &Feeder{
		Instrument: &orm.Instrument{Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT", Kind: orm.KindSpot},
		Deps: &RuntimeDeps{
			Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Clock: clock, Symbols: testMarketCatalog(exgmarket.MarketsOf(testVenue("binance", banexg.MarketLinear)))},
		},
		CallBack: func(evt *orm.DataSeries) {
			calls++
			if clock.TimeMS() != primaryTime || evt.EndMS != 120_000 {
				t.Fatalf("primary clock=%d, reference end=%d", clock.TimeMS(), evt.EndMS)
			}
		},
	}
	if err := feeder.FireCallBacks("1m", 60_000, []*orm.DataSeries{{TimeMS: 60_000, EndMS: 120_000}}); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || clock.TimeMS() != primaryTime {
		t.Fatalf("reference callbacks=%d, primary clock=%d", calls, clock.TimeMS())
	}
}

func TestHistoricalCoverageForFeederRequiresStrictHistoricalReplay(t *testing.T) {
	coverage := &config.HistoricalCoverageConfig{
		BaselineEndMS: 500,
		Bars: map[string]map[string][]config.HistoricalCoverageRange{
			"BNB/USDT:USDT": {"5m": {{StartMS: 100, StopMS: 400}}},
		},
	}
	coverageDeps := func(backtest, strict, noDownload bool) *RuntimeDeps {
		return &RuntimeDeps{
			Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBy(backtest, false))), Config: config.NewSpecWithDirs(&config.Config{
				BTStrict: strict, BTNoKlineDownload: noDownload, HistoricalCoverage: coverage,
			}, "", "")},
		}
	}
	if got := historicalCoverageForFeederWithRuntime(nil, "BNB/USDT:USDT"); got != nil {
		t.Fatalf("nil runtime dependencies received historical coverage: %#v", got)
	}
	for _, test := range []struct {
		name       string
		backtest   bool
		strict     bool
		noDownload bool
	}{
		{name: "non-strict backtest", backtest: true, noDownload: true},
		{name: "download-enabled backtest", backtest: true, strict: true},
		{name: "live", strict: true, noDownload: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			deps := coverageDeps(test.backtest, test.strict, test.noDownload)
			if got := historicalCoverageForFeederWithRuntime(deps, "BNB/USDT:USDT"); got != nil {
				t.Fatalf("feeder received historical coverage: %#v", got)
			}
		})
	}
	strictDeps := coverageDeps(true, true, true)
	known := historicalCoverageForFeederWithRuntime(strictDeps, "BNB/USDT:USDT")
	if known == nil || !known.Allows("5m", 200) {
		t.Fatalf("strict historical feeder lost known coverage: %#v", known)
	}
	missing := historicalCoverageForFeederWithRuntime(strictDeps, "BTC/USDT:USDT")
	if missing == nil || missing.Allows("5m", 200) || missing.Allows("5m", 500) {
		t.Fatalf("missing symbol did not fail closed across the extension tail: %#v", missing)
	}
}

func TestFeederHistoricalCoverageFiltersStateAndCache(t *testing.T) {
	called := make([]int64, 0, 1)
	state := &pipeline.BarAssembler{TimeFrame: "8h", TFSecs: 8 * 60 * 60}
	feeder := &Feeder{
		Instrument: &orm.Instrument{Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"},
		CallBack:   func(evt *orm.DataSeries) { called = append(called, evt.TimeMS) },
		TfBars:     make(map[string][]*orm.DataSeries),
		coverage: &config.HistoricalCoverageConfig{
			BaselineEndMS: 500,
			Bars: map[string]map[string][]config.HistoricalCoverageRange{
				"BTC/USDT:USDT": {"8h": {{StartMS: 200, StopMS: 300}}},
			},
		},
	}
	if rows := feeder.onStateOhlcvs(state, []*orm.DataSeries{{TimeMS: 100}}, true); len(rows) != 0 {
		t.Fatalf("excluded rows reached state: %v", rows)
	}
	if state.Latest != nil || len(feeder.TfBars["8h"]) != 0 || len(called) != 0 {
		t.Fatalf("excluded row polluted state/cache: state=%#v cache=%v callbacks=%v", state, feeder.TfBars, called)
	}
	if rows := feeder.onStateOhlcvs(state, []*orm.DataSeries{{TimeMS: 500}}, true); len(rows) != 1 {
		t.Fatalf("post-baseline row was filtered: %v", rows)
	}
	if state.Latest == nil || state.Latest.TimeMS != 500 || len(feeder.TfBars["8h"]) != 1 || len(called) != 1 {
		t.Fatalf("post-baseline row did not reach state/cache: state=%#v cache=%v callbacks=%v", state, feeder.TfBars, called)
	}
}

func TestFeederHistoricalCoverageRecomputesLastCompletedRow(t *testing.T) {
	called := make([]int64, 0, 1)
	state := &pipeline.BarAssembler{TimeFrame: "8h", TFSecs: 8 * 60 * 60}
	feeder := &Feeder{
		Instrument: &orm.Instrument{Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"},
		CallBack:   func(evt *orm.DataSeries) { called = append(called, evt.TimeMS) },
		TfBars:     make(map[string][]*orm.DataSeries),
		coverage: &config.HistoricalCoverageConfig{
			BaselineEndMS: 500,
			Bars: map[string]map[string][]config.HistoricalCoverageRange{
				"BTC/USDT:USDT": {"8h": {{StartMS: 100, StopMS: 200}}},
			},
		},
	}
	rows := feeder.onStateOhlcvs(state, []*orm.DataSeries{{TimeMS: 100}, {TimeMS: 200}}, false)
	if len(rows) != 1 || rows[0].TimeMS != 100 || state.WaitBar != nil || len(called) != 1 || called[0] != 100 ||
		len(feeder.TfBars["8h"]) != 1 {
		t.Fatalf("completed covered row was delayed: rows=%v state=%#v cache=%v callbacks=%v",
			rows, state, feeder.TfBars, called)
	}
}

func TestFeederPhysicalCoverageOnlyAppliesToInternalPhysicalState(t *testing.T) {
	const hourMS = int64(60 * 60 * 1000)
	const symbol = "BTC/USDT:USDT"
	coverage := &config.HistoricalCoverageConfig{
		BaselineEndMS: 10 * hourMS,
		Bars: map[string]map[string][]config.HistoricalCoverageRange{
			symbol: {"8h": {{StartMS: 0, StopMS: 10 * hourMS}}},
		},
		PhysicalBars: map[string]map[string][]config.HistoricalCoverageRange{
			symbol: {"1h": {{StartMS: 0, StopMS: 10 * hourMS}}},
		},
	}

	t.Run("internal physical state accepts authorized row", func(t *testing.T) {
		state := &pipeline.BarAssembler{TimeFrame: "1h", TFSecs: 60 * 60, PhysicalOnly: true}
		var called []*orm.DataSeries
		feeder := &Feeder{
			Instrument: &orm.Instrument{Symbol: symbol},
			States:     []*pipeline.BarAssembler{state},
			CallBack:   func(evt *orm.DataSeries) { called = append(called, evt) },
			TfBars:     make(map[string][]*orm.DataSeries),
			coverage:   coverage,
		}
		row := &orm.DataSeries{TimeMS: hourMS}

		if rows := feeder.onStateOhlcvs(state, []*orm.DataSeries{row}, true); len(rows) != 1 {
			t.Fatalf("physical row was filtered: %v", rows)
		}
		if state.Latest != row || len(feeder.TfBars["1h"]) != 1 || len(called) != 1 ||
			called[0].TimeMS != hourMS || called[0].TimeFrame != "1h" {
			t.Fatalf("physical row did not reach state/cache/callback: state=%#v cache=%v callbacks=%v",
				state, feeder.TfBars, called)
		}
		waiting := &orm.DataSeries{TimeMS: 2 * hourMS}
		if rows := feeder.onStateOhlcvs(state, []*orm.DataSeries{waiting}, false); len(rows) != 0 ||
			state.WaitBar != waiting || len(feeder.TfBars["1h"]) != 1 || len(called) != 1 {
			t.Fatalf("unfinished physical row fired early: rows=%v state=%#v cache=%v callbacks=%v",
				rows, state, feeder.TfBars, called)
		}
	})

	t.Run("explicit state still requires logical coverage", func(t *testing.T) {
		state := &pipeline.BarAssembler{TimeFrame: "1h", TFSecs: 60 * 60}
		var called []*orm.DataSeries
		feeder := &Feeder{
			Instrument: &orm.Instrument{Symbol: symbol},
			States:     []*pipeline.BarAssembler{state},
			CallBack:   func(evt *orm.DataSeries) { called = append(called, evt) },
			TfBars:     make(map[string][]*orm.DataSeries),
			coverage:   coverage,
		}

		if rows := feeder.onStateOhlcvs(state, []*orm.DataSeries{{TimeMS: hourMS}}, true); len(rows) != 0 {
			t.Fatalf("explicit row bypassed logical coverage: %v", rows)
		}
		if state.Latest != nil || len(feeder.TfBars["1h"]) != 0 || len(called) != 0 {
			t.Fatalf("rejected row polluted state/cache/callback: state=%#v cache=%v callbacks=%v",
				state, feeder.TfBars, called)
		}
	})
}

func TestFeederKeepsUnfinishedProvedListingBucketWaiting(t *testing.T) {
	const hour = int64(60 * 60 * 1000)
	symbol := "WLD/USDT:USDT"
	state := &pipeline.BarAssembler{TimeFrame: "8h", TFSecs: 8 * 60 * 60}
	called := make([]int64, 0, 1)
	coverage := &config.HistoricalCoverageConfig{
		BaselineEndMS: 24 * hour,
		Bars: map[string]map[string][]config.HistoricalCoverageRange{
			symbol: {
				"8h": {{StartMS: 4 * hour, StopMS: 24 * hour}},
				"1h": {{StartMS: 4 * hour, StopMS: 24 * hour}},
				"1m": {{StartMS: 4 * hour, StopMS: 24 * hour}},
			},
		},
	}
	feeder := &Feeder{
		Instrument: &orm.Instrument{ID: 7, Scope: "binance", Symbol: symbol, ListMs: 4 * hour},
		Deps: &RuntimeDeps{
			Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Clock: btime.NewClockState(true, nil), Config: config.NewSpecWithDirs(&config.Config{
				BTStrict: true, BTNoKlineDownload: true, HistoricalCoverage: coverage,
			}, "", "")},
		},
		CallBack: func(evt *orm.DataSeries) { called = append(called, evt.TimeMS) },
		TfBars:   make(map[string][]*orm.DataSeries),
		coverage: coverage,
	}
	row := &orm.DataSeries{TimeMS: 0}
	if rows := feeder.onStateOhlcvs(state, []*orm.DataSeries{row}, false); len(rows) != 0 ||
		state.WaitBar != row || len(called) != 0 {
		t.Fatalf("unfinished listing bucket fired early: rows=%v wait=%v callbacks=%v", rows, state.WaitBar, called)
	}
}

func TestSeriesFeederWarmupStateUsesLastAllowedRow(t *testing.T) {
	called := make([]int64, 0, 1)
	state := &pipeline.BarAssembler{TimeFrame: "1h", TFSecs: 3600}
	feeder := &SeriesFeeder{Feeder: Feeder{
		Instrument: &orm.Instrument{Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"},
		CallBack:   func(evt *orm.DataSeries) { called = append(called, evt.TimeMS) },
		States:     []*pipeline.BarAssembler{state},
		coverage: &config.HistoricalCoverageConfig{
			BaselineEndMS: 500,
			Bars: map[string]map[string][]config.HistoricalCoverageRange{
				"BTC/USDT:USDT": {"1h": {{StartMS: 100, StopMS: 200}}},
			},
		},
	}}
	endMS := feeder.warmTf("1h", []*orm.DataSeries{{TimeMS: 100}, {TimeMS: 200}})
	wantEnd := int64(100 + 3600*1000)
	if endMS != wantEnd || state.SubNextMS != wantEnd || len(called) != 1 || called[0] != 100 {
		t.Fatalf("end=%d state=%d callbacks=%v want=%d", endMS, state.SubNextMS, called, wantEnd)
	}
}

func TestExplicitSeriesFeederRequiresRuntimeState(t *testing.T) {
	exs := &orm.Instrument{ID: 1, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"}
	if feeder, err := NewSeriesFeeder(nil, exs, nil, false); err == nil || feeder != nil {
		t.Fatalf("nil runtime dependencies returned feeder=%v err=%v", feeder, err)
	}
	if feeder, err := NewSeriesFeeder(&RuntimeDeps{
		Env: &rtenv.Env{},
	}, exs, nil, false); err == nil || feeder != nil {
		t.Fatalf("missing strategy state returned feeder=%v err=%v", feeder, err)
	}
	if feeder, err := NewDBSeriesFeeder(nil, exs, nil, false); err == nil || feeder != nil {
		t.Fatalf("nil historical runtime dependencies returned feeder=%v err=%v", feeder, err)
	}
	if feeder, err := NewDBSeriesFeeder(&RuntimeDeps{
		Env: &rtenv.Env{},
	}, exs, nil, false); err == nil || feeder != nil {
		t.Fatalf("missing historical strategy state returned feeder=%v err=%v", feeder, err)
	}
}

func TestExplicitSeriesFeedersRejectForeignRuntimeIdentityBeforeIO(t *testing.T) {
	deps := &RuntimeDeps{
		Env: &rtenv.Env{},

		Strategies:   engine.NewState(),
		Exchange:     &banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "owner", MarketType: banexg.MarketSpot}},
		ExchangeName: "owner",
		MarketType:   banexg.MarketSpot,
	}
	exs := &orm.Instrument{Scope: "foreign", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	if feeder, err := NewSeriesFeeder(deps, exs, nil, false); err == nil || feeder != nil || !strings.Contains(err.Error(), "does not match") {
		t.Fatalf("series feeder = %#v, error = %v, want identity mismatch", feeder, err)
	}
	if feeder, err := NewDBSeriesFeeder(deps, exs, nil, false); err == nil || feeder != nil || !strings.Contains(err.Error(), "does not match") {
		t.Fatalf("DB feeder = %#v, error = %v, want identity mismatch", feeder, err)
	}
}

func TestSeriesFeederWarmupUsesOnlyExplicitRuntimeState(t *testing.T) {
	const (
		symbol = "BTC/USDT:USDT"
		tf     = "1h"
	)

	exs := &orm.Instrument{ID: 7, Symbol: symbol}
	runtimeStrategies := engine.NewState()
	runtimeEnv := &ta.BarEnv{BarNum: 12}
	runtimeStrategies.SetEnv(strat.Key(exs, tf), runtimeEnv)
	otherRuntimeStrategies := engine.NewState()
	otherRuntimeEnv := &ta.BarEnv{BarNum: 34}
	otherRuntimeStrategies.SetEnv(strat.Key(exs, tf), otherRuntimeEnv)
	clock := btime.NewClockState(true, nil)
	seenWarmup := false
	feeder := &SeriesFeeder{Feeder: Feeder{
		Instrument: exs,
		Deps: &RuntimeDeps{
			Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Clock: clock},

			Strategies: runtimeStrategies,
		},
		CallBack: func(evt *orm.DataSeries) { seenWarmup = evt.IsWarmUp },
		TfBars:   make(map[string][]*orm.DataSeries),
	}}

	endMS, err := feeder.WarmTfWithErr(tf, []*orm.DataSeries{{TimeMS: 100}})
	if err != nil {
		t.Fatalf("warm explicit runtime: %v", err)
	}
	if want := int64(100 + 60*60*1000); endMS != want || clock.TimeMS() != want {
		t.Fatalf("end=%d clock=%d want=%d", endMS, clock.TimeMS(), want)
	}
	if !seenWarmup {
		t.Fatal("explicit warmup callback was not marked warm")
	}
	if runtimeEnv.BarNum != 0 {
		t.Fatalf("runtime env was not reset: BarNum=%d", runtimeEnv.BarNum)
	}
	if otherRuntimeEnv.BarNum != 34 {
		t.Fatalf("other runtime env was mutated: BarNum=%d", otherRuntimeEnv.BarNum)
	}
}

func TestFeederSubTfsRejectsMissingRuntimeExchange(t *testing.T) {
	feeder := &Feeder{Instrument: &orm.Instrument{Scope: "not-a-real-exchange", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}}
	if added := feeder.SubTfs([]string{"1m"}, false); added != nil {
		t.Fatalf("added timeframes = %v, want nil", added)
	}
}

func TestFeederSubTfsHandlesEmptyState(t *testing.T) {
	feeder := &Feeder{Deps: &RuntimeDeps{
		Env:      &rtenv.Env{},
		Exchange: &banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "test", MarketType: banexg.MarketSpot}}}}
	if added := feeder.SubTfs(nil, true); len(added) != 0 {
		t.Fatalf("added timeframes = %v, want empty", added)
	}
	if len(feeder.States) != 0 || feeder.Hour != nil {
		t.Fatalf("empty subscription retained state: states=%v hour=%v", feeder.States, feeder.Hour)
	}
}

/*
WarmTfs
Warm-up cycle data. When dynamically adding cycles to an existing HistDataFeeder, this method should be called to warm up the data.
If TaEnv already exists it will be reset.

LiveFeeder should also call this function when initializing
The incoming bars are the K-lines after the restoration of rights.

Returns the ending timestamp (i.e. the starting timestamp of the next bar)
预热周期数据。当动态添加周期到已有的HistDataFeeder时，应调用此方法预热数据。
如果TaEnv已存在会被重置。

	LiveFeeder在初始化时也应当调用此函数
	传入的bars是复权后的K线

返回结束的时间戳（即下一个bar开始时间戳）
*/
func (f *SeriesFeeder) warmTf(tf string, rows []*orm.DataSeries) int64 {
	lastMS, err := f.WarmTfWithErr(tf, rows)
	if err != nil {
		f.Deps.Logger().Error("warm kline callback fail", zap.String("pair", f.Symbol), zap.String("tf", tf), zap.Error(err))
		return 0
	}
	return lastMS
}

/*
Update State and trigger callback (internal automatic restoration)
bars original unweighted K-line
更新State并触发回调（内部自动复权）
bars 原始未复权的K线
*/
func (f *Feeder) onStateOhlcvs(state *pipeline.BarAssembler, rows []*orm.DataSeries, lastOk bool) []*orm.DataSeries {
	finishRows, err := f.onStateOhlcvsWithErr(state, rows, lastOk)
	if err != nil {
		f.Deps.Logger().Error("fire kline callback fail", zap.String("pair", f.Symbol), zap.Error(err))
	}
	return finishRows
}

func latestSeriesOHLCV(rows []*orm.DataSeries) bool {
	return len(rows) > 0 && rows[len(rows)-1] != nil && rows[len(rows)-1].HasOHLCV()
}
