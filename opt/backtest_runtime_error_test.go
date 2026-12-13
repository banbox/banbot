package opt

import (
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	trd "github.com/banbox/banbot/biz/trader"
	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	datareplay "github.com/banbox/banbot/data/replay"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	ta "github.com/banbox/banta"
)

func TestBackTestRuntimeErrorIsReturnedAfterLoop(t *testing.T) {
	runErr := errs.NewMsg(core.ErrRunTime, "series too many")
	bt := &BackTest{BackTestLite: &BackTestLite{runErr: runErr}}
	if got := bt.resolveLoopError(nil); got != runErr {
		t.Fatalf("resolveLoopError = %v, want runtime error", got)
	}
}

func TestBackTestLiteRuntimeErrorIsReturnedAfterProviderLoop(t *testing.T) {
	runErr := errs.NewMsg(core.ErrRunTime, "series too many")
	bt := &BackTestLite{runErr: runErr}
	if got := bt.resolveLoopError(nil); got != runErr {
		t.Fatalf("resolveLoopError = %v, want runtime error", got)
	}
}

func TestBackTestPreservesFirstRuntimeError(t *testing.T) {
	first := errs.NewMsg(core.ErrRunTime, "first")
	second := errs.NewMsg(core.ErrRunTime, "second")
	bt := &BackTestLite{}
	bt.setRunError(first)
	bt.setRunError(second)
	if bt.runErr != first {
		t.Fatalf("runErr = %v, want first error", bt.runErr)
	}
}

func TestBackTestAfterCallbackIsRuntimeOwned(t *testing.T) {
	state, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)
	runtimeBacktest := &BackTest{BackTestLite: &BackTestLite{
		Trader: newBacktestTraderForTest(t, &biz.RuntimeDeps{
			Env: &rtenv.Env{Core: state},
		}),
	}}
	ownedCalls := 0
	runtimeBacktest.SetAfterBacktest(func(*BackTest) { ownedCalls++ })
	runtimeBacktest.runAfterBacktestCallback()
	if ownedCalls != 1 {
		t.Fatalf("runtime callback calls = %d, want 1", ownedCalls)
	}

	(&BackTest{}).runAfterBacktestCallback()
}

func TestNewBackTestLiteOwnsBatchState(t *testing.T) {
	first := newBackTestLiteForTest(t, &biz.RuntimeDeps{
		Env: &rtenv.Env{},
	}, ModeTrial, nil, nil, nil)
	second := newBackTestLiteForTest(t, &biz.RuntimeDeps{
		Env: &rtenv.Env{},
	}, ModeTrial, nil, nil, nil)
	first.dp.Terminate()
	second.dp.Terminate()
	firstState := first.Trader.BatchState()
	secondState := second.Trader.BatchState()
	if firstState == nil || secondState == nil || firstState == secondState {
		t.Fatal("backtests must own distinct batch states")
	}
	zero := &BackTestLite{}
	zeroState := zero.batchStateForRun()
	if zeroState == nil || zeroState != zero.Trader.BatchState() {
		t.Fatal("zero-value backtest did not lazily create a private batch state")
	}
}

func TestBackTestLiteCanUseCompositionRootBatchState(t *testing.T) {
	state := engine.NewBatchState()
	bt := newBackTestLiteForTest(t, &biz.RuntimeDeps{
		Env:   &rtenv.Env{},
		Batch: state}, ModeTrial, nil, nil, nil)
	if bt.dp != nil {
		bt.dp.Terminate()
	}
	if bt.Trader.BatchState() != state {
		t.Fatal("backtest replaced owner batch state")
	}
}

func TestHistoricalReferenceCutoffPreservesNextPrimaryBatchTimestamp(t *testing.T) {
	const previousClose int64 = 60_000
	const nextClose int64 = 120_000
	const cutoff = nextClose - 1_000
	state, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)
	state.SetMode(core.ModeBacktest)
	lite := newBackTestLiteForTest(t, &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: state},
	}, ModeTrial, nil, nil, nil)
	t.Cleanup(lite.dp.Terminate)
	bt := &BackTest{BackTestLite: lite, hasMarketReferences: true, historicalCloseMS: []int64{cutoff}}
	deps := bt.RuntimeDependencies()
	bt.SetTimeMS(previousClose)
	deps.Batch.SetLastBatchMS(previousClose)
	var decisions []int64
	strategy := &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "cutoff",
		},
		Handlers: strat.Handlers{
			OnBatchJobs: func([]*strat.StratJob) {
				decisions = append(decisions, bt.TimeMS())
			},
		},
	}
	job := &strat.StratJob{Strat: strategy, Ins: &orm.Instrument{Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}, Env: &ta.BarEnv{}}
	add := func(closeMS int64) {
		deps.Batch.AddTask("1m_default_cutoff", "primary", &strat.JobEnv{Job: job}, 60_000, closeMS+core.DelayBatchMS)
	}
	add(previousClose)
	if err := bt.closeHistoricalBoundaries(nextClose); err != nil {
		t.Fatal(err)
	}
	bt.dispatchEarlierBatches(nextClose, false)
	add(nextClose)
	bt.dispatchEarlierBatches(nextClose+60_000, false)
	if len(decisions) != 2 || decisions[0] != previousClose || decisions[1] != nextClose {
		t.Fatalf("batch decision times = %v, want [%d %d]", decisions, previousClose, nextClose)
	}
}

func TestHistoricalCloseBoundariesPreserveLegacyAndSequenceInTime(t *testing.T) {
	runRange := &config.TimeTuple{StartMS: 10, EndMS: 200}
	legacy := historicalCloseBoundaries(&config.HistoricalCoverageConfig{BaselineEndMS: 100}, runRange)
	if len(legacy) != 1 || legacy[0] != 100 {
		t.Fatalf("legacy close boundaries = %v, want [100]", legacy)
	}
	boundaries := historicalCloseBoundaries(&config.HistoricalCoverageConfig{
		BaselineEndMS: 100, HistoricalResultEndMS: 160,
	}, runRange)
	if len(boundaries) != 2 || boundaries[0] != 100 || boundaries[1] != 160 {
		t.Fatalf("historical close boundaries = %v, want [100 160]", boundaries)
	}
	equal := historicalCloseBoundaries(&config.HistoricalCoverageConfig{
		BaselineEndMS: 100, HistoricalResultEndMS: 100,
	}, runRange)
	if len(equal) != 1 || equal[0] != 100 {
		t.Fatalf("equal close boundaries = %v, want [100]", equal)
	}
	bt := &BackTest{historicalCloseMS: boundaries}
	if bt.shouldCloseHistoricalBoundary(99) || !bt.shouldCloseHistoricalBoundary(100) {
		t.Fatal("historical baseline boundary predicate is incorrect")
	}
	bt.historicalCloseIndex++
	if bt.shouldCloseHistoricalBoundary(159) || !bt.shouldCloseHistoricalBoundary(160) {
		t.Fatal("historical result boundary predicate is incorrect")
	}
}

func TestBackTestLiteOptimizationLiquidationDoesNotStopLiveRuntime(t *testing.T) {
	originalStopAll := core.StopAll
	t.Cleanup(func() {
		core.StopAll = originalStopAll
	})
	liveStopCalls := 0
	core.StopAll = func() { liveStopCalls++ }
	bt := &BackTestLite{
		mode: ModeTrial,
		dp:   newHistProviderForTest(t),
	}

	bt.onLiquidation("BTC/USDT")

	if liveStopCalls != 0 {
		t.Fatalf("live StopAll calls = %d, want 0", liveStopCalls)
	}
}

func newHistProviderForTest(t *testing.T) *datareplay.HistProvider {
	t.Helper()
	deps := completeBacktestDepsForTest(&biz.RuntimeDeps{
		Env: &rtenv.Env{},
	})
	provider, err := datareplay.NewHistProvider(deps.DataDeps(), nil, nil, nil, false, nil)
	if err != nil {
		t.Fatalf("build historical provider: %v", err)
	}
	return provider
}

func newBackTestLiteForTest(t *testing.T, deps *biz.RuntimeDeps, mode BacktestMode, onBar data.FnDataSeries, getEnd data.FnGetInt64, pbar *cliui.StagedPrg) *BackTestLite {
	deps = completeBacktestDepsForTest(deps)
	trader := newBacktestTraderForTest(t, deps)
	return newBackTestLite(trader, deps.Symbols, mode, onBar, getEnd, pbar, deps.DataDeps())
}

func TestBackTestLiteConstructorRejectsMissingDependencies(t *testing.T) {
	lite, err := NewBackTestLite(&biz.RuntimeDeps{
		Env: &rtenv.Env{},
	}, ModeTrial, nil, nil, nil)
	if lite != nil || err == nil {
		t.Fatalf("incomplete constructor returned %v, %v", lite, err)
	}
}

func TestBackTestInternalHelpersRejectLegacyTrader(t *testing.T) {
	lite := newBackTestLite(trd.Trader{}, nil, ModeTrial, nil, nil, nil, nil)
	if lite.runErr == nil {
		t.Fatal("internal lite helper accepted a legacy trader")
	}
	if _, err := newBackTest(trd.Trader{}, nil, ModeTrial, "", nil); err == nil {
		t.Fatal("internal backtest helper accepted a legacy trader")
	}
}

func TestBacktestReferenceBarLeavesPrimaryAccountingPending(t *testing.T) {
	state, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)
	state.SetMode(core.ModeBacktest)
	// one linear market: the spot instrument of the same venue is outside it, a reference instrument
	symbols := catalog.NewCatalogForVenue("test")
	spot := &orm.Instrument{ID: 71, Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	if err := symbols.SetInstruments([]*orm.Instrument{spot}); err != nil {
		t.Fatal(err)
	}
	const initialTime = 60_000
	bt := &BackTest{
		BackTestLite: &BackTestLite{
			Trader: newBacktestTraderForTest(t, &biz.RuntimeDeps{
				Env: &rtenv.Env{Core: state, Symbols: symbols, Markets: exgmarket.MarketsOf(newBacktestRuntimeExchangeStub("test", banexg.MarketLinear)), Config: config.NewSpec(&config.Config{Markets: config.SingleMarket("crypto", "test", banexg.MarketLinear)})},
			}),
			BTResult: &BTResult{lastTime: initialTime},
		},
		nextRefresh: 120_000,
	}
	bt.SetTimeMS(initialTime)
	bt.setCheckWallets(true)
	strategy := &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "causal",
		},
	}
	job := &strat.StratJob{Ins: spot, Strat: strategy, DataHub: strat.NewDataHub()}
	env, envErr := ta.NewBarEnv(spot.Scope, "", spot.Symbol, "1m")
	if envErr != nil {
		t.Fatal(envErr)
	}
	job.Env = env
	deps := bt.RuntimeDependencies()
	deps.Strategies.SetEnv(strat.Key(spot, "1m"), env)
	deps.Strategies.SetInfoJobMap(deps.DefaultAccount, series.DataSubKey(orm.SeriesSourceKline, spot.ID, "1m"), job)
	var order []string
	strategy.OnData = func(*strat.StratJob, *strat.DataEvent) { order = append(order, "reference") }
	strategy.OnBatchJobs = func([]*strat.StratJob) {
		if bt.TimeMS() != initialTime {
			t.Fatalf("trade batch timestamp = %d, want %d", bt.TimeMS(), initialTime)
		}
		order = append(order, "trade batch")
	}
	deps.Batch.SetLastBatchMS(initialTime)
	deps.Batch.AddTask("1m_default_causal", "primary", &strat.JobEnv{Job: job}, 60_000, initialTime+core.DelayBatchMS)
	ref := orm.NewDataSeriesFromKline(spot, "1m", &banexg.Kline{
		Time: 120_000, Open: 100, High: 100, Low: 100, Close: 100, Volume: 1,
	}, nil, false, true)
	bt.historicalCloseMS = []int64{ref.EndMS}
	bt.FeedDataSeries(ref)
	if bt.historicalCloseIndex != 0 {
		t.Fatal("reference bar ending at a cutoff advanced the historical boundary")
	}
	if bt.runErr != nil {
		t.Fatal(bt.runErr)
	}
	if bt.TimeMS() != initialTime || bt.lastTime != initialTime || bt.BarNum != 0 || bt.TimeNum != 0 || bt.eqDirty {
		t.Fatal("reference bar changed the primary accounting clock or counters")
	}
	if !bt.checkWallets() || bt.nextRefresh != 120_000 {
		t.Fatal("reference bar consumed a pending primary wallet or pair refresh")
	}
	if len(order) != 2 || order[0] != "trade batch" || order[1] != "reference" {
		t.Fatalf("callbacks = %v, want pending trade batch before new reference data", order)
	}
}
