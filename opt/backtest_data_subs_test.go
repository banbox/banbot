package opt

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

func backtestTestCatalog(t *testing.T, sources ...string) *datasource.DataSourceCatalog {
	t.Helper()
	catalog := datasource.NewDataSourceCatalog()
	for _, name := range sources {
		source, err := datasource.NewFuncDataSource(
			orm.NewSeriesInfo(name, "1d", []orm.SeriesField{{Name: "value", Type: "float", Role: "value"}}),
			func(context.Context, *series.DataSub, int64, int64) ([]*orm.DataRecord, error) { return nil, nil }, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := catalog.RegisterDataSource(source); err != nil {
			t.Fatal(err)
		}
	}
	return catalog
}

func TestBackTestInitEnsuresThirdPartyBeforeLoop(t *testing.T) {
	job := &strat.StratJob{
		Ins: &orm.Instrument{ID: 7, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		Strat: &strat.TradeStrat{
			Spec: strat.Spec{
				Name: "stg",
			},
			Handlers: strat.Handlers{
				OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
					return []*series.DataSub{{Source: "macro", Ins: s.Ins, TimeFrame: "1d", WarmupNum: 2}}
				},
			},
		},
	}
	deps := completeBacktestDepsForTest(&biz.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSpec(&config.Config{
			TimeRange: &config.TimeTuple{StartMS: 100_000, EndMS: 200_000},
			Accounts:  map[string]*config.AccountConfig{"default": {}},
		})},
	})
	steps := make([]string, 0, 3)
	deps.Strategies.SetJobMap(deps.DefaultAccount, strat.Key(job.Ins, "1h"), map[string]*strat.StratJob{"stg": job})
	bt := &BackTest{BackTestLite: &BackTestLite{Trader: newBacktestTraderForTest(t, deps)}}
	bt.seriesRuntime = datasource.NewSeriesRuntimeWithCatalog(backtestTestCatalog(t, "macro"), nil)
	bt.seriesRuntime.EnsureFunc = func(ctx context.Context, plan *datasource.ThirdPartySeriesBootstrap) *errs.Error {
		steps = append(steps, fmt.Sprintf("ensure:%d:%d", plan.StartMS, plan.EndMS))
		if len(plan.Subs) != 1 || plan.Subs[0].Source != "macro" {
			t.Fatalf("unexpected bootstrap plan subs: %+v", plan.Subs)
		}
		return nil
	}
	bt.loopMainFn = func() *errs.Error {
		steps = append(steps, "loop")
		return nil
	}
	if _, err := bt.ensureThirdPartySeriesRange(); err != nil {
		t.Fatalf("ensureThirdPartySeriesRange failed: %v", err)
	}
	if err := bt.loopMainFn(); err != nil {
		t.Fatalf("loopMainFn failed: %v", err)
	}
	want := []string{"ensure:-172700000:200000", "loop"}
	if !reflect.DeepEqual(steps, want) {
		t.Fatalf("unexpected backtest order\nwant: %+v\n got: %+v", want, steps)
	}
}

func TestBacktestKlineDownloadUsesRuntimeConfig(t *testing.T) {
	deps := completeBacktestDepsForTest(&biz.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSpec(&config.Config{
			Accounts: map[string]*config.AccountConfig{"default": {}},
		})},
	})
	if !backtestKlineDownloadAllowed(ModeFull, deps) {
		t.Fatal("normal backtests should download missing klines by default")
	}
	if backtestKlineDownloadAllowed(ModeTrial, deps) {
		t.Fatal("optimization backtests should not download klines")
	}
	deps.Config = config.NewSpec(&config.Config{BTNoKlineDownload: true, Accounts: map[string]*config.AccountConfig{"default": {}}})
	if backtestKlineDownloadAllowed(ModeFull, deps) {
		t.Fatal("bt_no_kline_download should disable implicit kline downloads")
	}
}

func TestBackTestEnsureThirdPartyRangeUsesWarmupDepthAndRunWindow(t *testing.T) {
	deps := completeBacktestDepsForTest(&biz.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSpec(&config.Config{
			TimeRange: &config.TimeTuple{StartMS: 500_000, EndMS: 800_000}, Accounts: map[string]*config.AccountConfig{"default": {}},
		})},
	})
	job := &strat.StratJob{Ins: &orm.Instrument{ID: 11, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}, Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "macro",
		},
		Handlers: strat.Handlers{
			OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
				return []*series.DataSub{{Source: "macro", Ins: s.Ins, TimeFrame: "1d", WarmupNum: 3}}
			},
		},
	}}
	deps.Strategies.SetJobMap(deps.DefaultAccount, strat.Key(job.Ins, "1h"), map[string]*strat.StratJob{"macro": job})

	var gotStart, gotEnd int64
	bt := &BackTest{BackTestLite: &BackTestLite{Trader: newBacktestTraderForTest(t, deps)}}
	bt.seriesRuntime = datasource.NewSeriesRuntimeWithCatalog(backtestTestCatalog(t, "macro"), nil)
	bt.seriesRuntime.EnsureFunc = func(ctx context.Context, plan *datasource.ThirdPartySeriesBootstrap) *errs.Error {
		gotStart, gotEnd = plan.StartMS, plan.EndMS
		return nil
	}

	if _, err := bt.ensureThirdPartySeriesRange(); err != nil {
		t.Fatalf("ensureThirdPartySeriesRange failed: %v", err)
	}
	if gotStart != -258700000 || gotEnd != 800_000 {
		t.Fatalf("unexpected ensure range start=%d end=%d", gotStart, gotEnd)
	}
}

func TestBackTestEnsureFailureStopsBeforeLoop(t *testing.T) {
	deps := completeBacktestDepsForTest(&biz.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSpec(&config.Config{
			TimeRange: &config.TimeTuple{StartMS: 1_000, EndMS: 2_000}, Accounts: map[string]*config.AccountConfig{"default": {}},
		})},
	})
	job := &strat.StratJob{Ins: &orm.Instrument{ID: 5, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}, Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "macro",
		},
		Handlers: strat.Handlers{
			OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
				return []*series.DataSub{{Source: "macro", Ins: s.Ins, TimeFrame: "1d", WarmupNum: 1}}
			},
		},
	}}
	deps.Strategies.SetJobMap(deps.DefaultAccount, strat.Key(job.Ins, "1h"), map[string]*strat.StratJob{"macro": job})
	bt := &BackTest{BackTestLite: &BackTestLite{Trader: newBacktestTraderForTest(t, deps)}}
	bt.seriesRuntime = datasource.NewSeriesRuntimeWithCatalog(backtestTestCatalog(t, "macro"), nil)
	bt.seriesRuntime.EnsureFunc = func(ctx context.Context, plan *datasource.ThirdPartySeriesBootstrap) *errs.Error {
		return errs.NewMsg(core.ErrRunTime, "bootstrap ensure source=macro sid=5 tf=1d phase=ensure: fail")
	}
	loopCalls := 0
	bt.loopMainFn = func() *errs.Error {
		loopCalls++
		return nil
	}

	_, err := bt.ensureThirdPartySeriesRange()
	if err == nil || !strings.Contains(err.Short(), "phase=ensure") {
		t.Fatalf("expected ensure phase error, got %v", err)
	}
	if loopCalls != 0 {
		t.Fatalf("expected ensure failure to stop before loop, got loop=%d", loopCalls)
	}
}

func TestBackTestBootstrapRangeSkipsWhenNoThirdPartySubs(t *testing.T) {
	timeRange := &config.TimeTuple{StartMS: 1_000, EndMS: 2_000}

	plan, err := backtestBootstrapPlanWithCatalog(context.Background(), datasource.NewDataSourceCatalog(), nil, timeRange)
	if err != nil {
		t.Fatalf("backtestBootstrapPlanWithCatalog returned error: %v", err)
	}
	if plan.HasSubs() || plan.StartMS != timeRange.StartMS || plan.EndMS != timeRange.EndMS {
		t.Fatalf("expected no bootstrap subs with range preserved, got %+v", plan)
	}
}

func TestBacktestBootstrapPlanWithCatalogUsesExplicitCatalog(t *testing.T) {
	const sourceName = "opt_runtime_catalog_plan_test"
	catalog := datasource.NewDataSourceCatalog()
	source, err := datasource.NewFuncDataSource(
		orm.NewSeriesInfo(sourceName, "1d", []orm.SeriesField{{Name: "runtime_field", Type: "float", Role: "value"}}),
		func(context.Context, *series.DataSub, int64, int64) ([]*orm.DataRecord, error) {
			return nil, nil
		}, nil,
	)
	if err != nil {
		t.Fatalf("new data source: %v", err)
	}
	if err := catalog.RegisterDataSource(source); err != nil {
		t.Fatalf("register data source: %v", err)
	}

	job := &strat.StratJob{
		Ins: &orm.Instrument{ID: 101, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
					return []*series.DataSub{{Source: sourceName, Ins: s.Ins, TimeFrame: "1d"}}
				},
			},
		},
	}
	plan, err := backtestBootstrapPlanWithCatalog(context.Background(), catalog, []*strat.StratJob{job}, &config.TimeTuple{StartMS: 100, EndMS: 200})
	if err != nil {
		t.Fatalf("backtestBootstrapPlanWithCatalog returned error: %v", err)
	}
	if len(plan.Subs) != 1 || plan.Subs[0].Source != sourceName ||
		!reflect.DeepEqual(plan.Subs[0].Fields, []string{"runtime_field"}) {
		t.Fatalf("explicit catalog was not used, got %+v", plan.Subs)
	}
}

func TestBacktestBootstrapPlanWithCatalogRejectsMissingCatalog(t *testing.T) {
	_, err := backtestBootstrapPlanWithCatalog(context.Background(), nil, nil, &config.TimeTuple{StartMS: 100, EndMS: 200})
	if err == nil || !strings.Contains(err.Error(), "explicit data source catalog") {
		t.Fatalf("expected explicit catalog error, got %v", err)
	}
}

func TestExplicitBacktestSeriesSyncDoesNotUseLegacyCatalog(t *testing.T) {
	state, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)
	state.SetMode(core.ModeBacktest)
	snapshot := config.NewSpec(&config.Config{TimeRange: &config.TimeTuple{StartMS: 100, EndMS: 200}})
	trader := newBacktestTraderForTest(t, &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: state, Config: snapshot},

		Strategies: engine.NewState(),
	})
	deps := trader.RuntimeDependencies()
	job := &strat.StratJob{
		Ins: &orm.Instrument{ID: 102, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
					return []*series.DataSub{{Source: "opt_runtime_missing_catalog_test", Ins: s.Ins, TimeFrame: "1d"}}
				},
			},
		},
	}
	deps.Strategies.SetJobMap(deps.DefaultAccount, strat.Key(job.Ins, "1h"), map[string]*strat.StratJob{"test": job})
	backtest := &BackTest{BackTestLite: &BackTestLite{Trader: trader}}
	backtest.seriesRuntime = datasource.NewSeriesRuntimeWithCatalog(nil, nil)
	ensureCalls := 0
	backtest.seriesRuntime.EnsureFunc = func(context.Context, *datasource.ThirdPartySeriesBootstrap) *errs.Error {
		ensureCalls++
		return nil
	}

	_, gotErr := backtest.syncThirdPartySeriesRange()
	if gotErr == nil || !strings.Contains(gotErr.Error(), "explicit data source catalog") {
		t.Fatalf("expected explicit catalog error, got %v", gotErr)
	}
	if ensureCalls != 0 {
		t.Fatalf("ensure callback ran after catalog validation failure: %d", ensureCalls)
	}
}

func TestBackTestCollectRuntimeSubsExcludeKlineWarmPath(t *testing.T) {
	job := &strat.StratJob{
		Ins: &orm.Instrument{ID: 13, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		Strat: &strat.TradeStrat{
			Spec: strat.Spec{
				Name: "mixed",
			},
			Handlers: strat.Handlers{
				OnPairInfos: func(s *strat.StratJob) []*strat.PairSub {
					return []*strat.PairSub{{Pair: "_cur_", TimeFrame: "1h", WarmupNum: 10}}
				},
				OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
					return []*series.DataSub{
						{Source: orm.SeriesSourceKline, Ins: s.Ins, TimeFrame: "4h", WarmupNum: 2},
						{Source: "macro", Ins: s.Ins, TimeFrame: "1d", WarmupNum: 3},
					}
				},
			},
		},
	}
	subs, err := datasource.NewDataSourceCatalog().CollectRuntimeDataSubs(engine.DataJobs([]*strat.StratJob{job}))
	if err != nil {
		t.Fatalf("CollectRuntimeDataSubs failed: %v", err)
	}
	if len(subs) != 1 {
		t.Fatalf("expected only non-kline runtime sub, got %+v", subs)
	}
	if subs[0].Source != "macro" || subs[0].TimeFrame != "1d" {
		t.Fatalf("unexpected runtime sub %+v", subs[0])
	}
}

func TestBackTestEnsureThirdPartyUsesLoadedJobs(t *testing.T) {
	deps := completeBacktestDepsForTest(&biz.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSpec(&config.Config{
			TimeRange: &config.TimeTuple{StartMS: 10_000, EndMS: 20_000}, Accounts: map[string]*config.AccountConfig{"default": {}},
		})},
	})
	job1 := &strat.StratJob{Ins: &orm.Instrument{ID: 21, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}, Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "a",
		},
		Handlers: strat.Handlers{
			OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
				return []*series.DataSub{{Source: "macro", Ins: s.Ins, TimeFrame: "1d", WarmupNum: 1}}
			},
		},
	}}
	job2 := &strat.StratJob{Ins: &orm.Instrument{ID: 22, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"}, Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "b",
		},
		Handlers: strat.Handlers{
			OnDataSubs: func(s *strat.StratJob) []*series.DataSub {
				return []*series.DataSub{{Source: "flow", Ins: s.Ins, TimeFrame: "1d", WarmupNum: 2}}
			},
		},
	}}
	deps.Strategies.SetJobMap(deps.DefaultAccount, strat.Key(job1.Ins, "1h"), map[string]*strat.StratJob{"a": job1})
	deps.Strategies.SetJobMap(deps.DefaultAccount, strat.Key(job2.Ins, "1h"), map[string]*strat.StratJob{"b": job2})

	var calls int
	bt := &BackTest{BackTestLite: &BackTestLite{Trader: newBacktestTraderForTest(t, deps)}}
	bt.seriesRuntime = datasource.NewSeriesRuntimeWithCatalog(backtestTestCatalog(t, "macro", "flow"), nil)
	bt.seriesRuntime.EnsureFunc = func(ctx context.Context, plan *datasource.ThirdPartySeriesBootstrap) *errs.Error {
		calls++
		if len(plan.Subs) != 2 {
			t.Fatalf("expected 2 runtime data subs, got %+v", plan.Subs)
		}
		return nil
	}
	if _, err := bt.ensureThirdPartySeriesRange(); err != nil {
		t.Fatalf("ensureThirdPartySeriesRange failed: %v", err)
	}
	if calls != 1 {
		t.Fatalf("expected single deduped ensure bootstrap call, got %d", calls)
	}
}
