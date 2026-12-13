package opt

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	trd "github.com/banbox/banbot/biz/trader"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
)

func completeBacktestDepsForTest(deps *biz.RuntimeDeps) *biz.RuntimeDeps {
	if deps.Core == nil {
		deps.Core = &core.State{}
	}
	// the venue of the default (spot) market is the default venue of the caller's catalog
	venue := "test"
	if deps.Symbols != nil && deps.Symbols.Venue() != "" {
		venue = deps.Symbols.Venue()
	}
	if deps.Markets.Len() == 0 {
		deps.Markets = exgmarket.MarketsOf(newBacktestRuntimeExchangeStub(venue, "spot"))
	}
	if deps.Clock == nil {
		deps.Clock = btime.NewClockState(deps.Core.IsBacktest(), nil)
	}
	if deps.Market == nil {
		deps.Market = marketstate.NewMarketState()
	}
	if deps.Batch == nil {
		deps.Batch = engine.NewBatchState()
	}
	if deps.Strategies == nil {
		deps.Strategies = engine.NewState()
	}
	if deps.Orders == nil {
		deps.Orders = ormo.NewOrderState()
	}
	if deps.Trading == nil {
		deps.Trading = biz.NewTradingState()
	}
	if deps.Config == nil {
		deps.Config = config.NewSpec(&config.Config{Accounts: map[string]*config.AccountConfig{"default": {}}})
	}
	if deps.Accounts == nil {
		deps.Accounts = rtenv.NewAccountBook(deps.Config.View().Accounts)
	}
	if deps.Accounts.Len() == 0 {
		deps.Accounts = rtenv.NewAccountBook(map[string]*config.AccountConfig{"default": {}})
	}
	if deps.Symbols == nil {
		deps.Symbols = ormCatalog.NewCatalogForVenue(venue)
	}
	if deps.DefaultAccount == "" {
		deps.DefaultAccount = "default"
	}
	if deps.Data == nil {
		deps.Data = data.NewRuntimeDeps(deps.Env, deps.Market, deps.Strategies, deps.Catalog, deps.Dump, deps.Callbacks)
	}
	if err := trd.BindRuntimeDeps(deps); err != nil {
		panic(err)
	}
	return deps
}

func newBacktestTraderForTest(t *testing.T, deps *biz.RuntimeDeps) trd.Trader {
	t.Helper()
	trader, err := trd.NewTrader(completeBacktestDepsForTest(deps))
	if err != nil {
		t.Fatal(err)
	}
	return trader
}

type backtestRuntimeExchangeStub struct {
	banexg.Venue
	info *banexg.ExgInfo
}

type panicBacktestRuntimeExchange struct{ banexg.Venue }

func (*panicBacktestRuntimeExchange) Info() *banexg.ExgInfo {
	panic("metadata unavailable")
}

func (e *backtestRuntimeExchangeStub) Info() *banexg.ExgInfo {
	return e.info
}

func newBacktestRuntimeExchangeStub(id, market string) *backtestRuntimeExchangeStub {
	return &backtestRuntimeExchangeStub{info: &banexg.ExgInfo{ID: id, MarketType: market}}
}

func TestBacktestRuntimeAdapterInfoPanicFailsClosed(t *testing.T) {
	state, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	state.SetMode(core.ModeBacktest)
	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(100)
	configSnapshot := config.NewSpecWithDirs(&config.Config{
		TimeRange: &config.TimeTuple{StartMS: 100, EndMS: 200},
		Accounts:  map[string]*config.AccountConfig{config.DefAcc: {}},
	}, t.TempDir(), "")
	symbols := ormCatalog.NewCatalogForVenue("runtime-exchange")
	lite := newBackTestLiteForTest(t, &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: state, Clock: clock, Config: configSnapshot, Symbols: symbols, Markets: exgmarket.MarketsOf(&panicBacktestRuntimeExchange{})},
	}, ModeTrial, nil, nil, nil)
	if lite == nil || lite.runErr == nil {
		t.Fatalf("adapter metadata panic was not captured: %#v", lite)
	}
	if !strings.Contains(lite.runErr.Error(), "adapter Info panicked") {
		t.Fatalf("adapter metadata error = %v, want panic detail", lite.runErr)
	}
	if err := (&BackTest{BackTestLite: lite}).Init(); err == nil {
		t.Fatal("BackTest.Init accepted an invalid adapter identity")
	}
	if lite.dp != nil {
		t.Cleanup(lite.dp.Terminate)
	}
}

func TestBacktestSeriesContextUsesRuntimeCore(t *testing.T) {
	oldContext := core.Ctx
	legacyContext, cancelLegacy := context.WithCancel(context.Background())
	cancelLegacy()
	core.Ctx = legacyContext
	t.Cleanup(func() { core.Ctx = oldContext })

	runtimeContext := context.Background()
	state, err := core.NewState(runtimeContext)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)
	trader := newBacktestTraderForTest(t, &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: state},
	})
	backtest := &BackTest{BackTestLite: &BackTestLite{Trader: trader}}
	got := backtest.backtestSeriesContext()
	select {
	case <-got.Done():
		t.Fatal("backtest series context inherited canceled legacy context")
	default:
	}
}

func TestSyncRuntimePairsUpdatesAdmissionState(t *testing.T) {
	cfg := &config.Config{Policies: []*config.RunPolicyConfig{{Pairs: []string{"POLICY/USDT"}}}}

	state, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)
	symbols := ormCatalog.NewCatalogForVenue("test")
	symbols.BindMarkets(exgmarket.MarketsOf(newBacktestRuntimeExchangeStub("test", "spot")))
	newIns := func(id int32, symbol, base string) *orm.Instrument {
		ins := &orm.Instrument{ID: id, Scope: "test", Kind: orm.KindSpot, Symbol: symbol, Base: base, Quote: "USDT"}
		symbols.Cache(ins)
		return ins
	}
	oldIns, nextIns, policyIns := newIns(1, "OLD/USDT", "OLD"), newIns(2, "NEW/USDT", "NEW"), newIns(3, "POLICY/USDT", "POLICY")
	state.SetPairs([]int32{oldIns.ID}, nil)
	state.SetPairBanUntil(oldIns.ID, 1)

	if err := syncRuntimePairsWithConfig(state, symbols, []*orm.Instrument{nextIns}, cfg); err != nil {
		t.Fatal(err)
	}

	if !slices.Equal(state.AdmissionPairs(), []int32{nextIns.ID}) || !state.PairEnabled(nextIns.ID) ||
		!state.PairEnabled(policyIns.ID) || state.PairEnabled(oldIns.ID) {
		t.Fatalf("runtime pair state = %#v/%v", state.AdmissionPairs(), state.AdmissionPairs())
	}
	if slices.Contains(state.BannedPairs(), oldIns.ID) {
		t.Fatal("removed pair retained its runtime ban state")
	}
}

// AllMarkets: this stub is not backed by a banexg base exchange, so it has no market table.
func (e *backtestRuntimeExchangeStub) AllMarkets() banexg.MarketMap { return nil }

func (e *backtestRuntimeExchangeStub) CurrencyByCode(string) *banexg.Currency { return nil }
