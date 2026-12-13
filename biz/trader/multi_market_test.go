package trader

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/tools/dataio"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// venueForTest is an adapter that only names a venue and lists spot markets.
func venueForTest(id string, symbols ...string) banexg.BanExchange {
	markets := make(banexg.MarketMap, len(symbols))
	for _, symbol := range symbols {
		markets[symbol] = &banexg.Market{Symbol: symbol, Type: banexg.MarketSpot, Spot: true}
	}
	return exgvenue.AsBanExchange(&banexg.Exchange{
		ExgInfo:     &banexg.ExgInfo{ID: id, MarketType: banexg.MarketSpot},
		MarketStore: banexg.MarketStore{Markets: markets},
	})
}

// twoMarketRuntimeForTest builds two markets on two venues: market "a" (venue-a, AAA/USDT, traded by acc-a) and
// market "b" (venue-b, BBB/USDT, traded by acc-b unless it is data-only), with a catalog bound to them.
func twoMarketRuntimeForTest(t *testing.T, brokerB bool) (*exgmarket.Markets, *ormCatalog.Catalog) {
	t.Helper()
	venueA, venueB := venueForTest("venue-a", "AAA/USDT"), venueForTest("venue-b", "BBB/USDT")
	markets := &exgmarket.Markets{}
	markets.AddMarket(&exgmarket.MarketCtx{Label: "a", Type: banexg.MarketSpot, Accounts: []string{"acc-a"}}, venueA, venueA)
	if brokerB {
		markets.AddMarket(&exgmarket.MarketCtx{Label: "b", Type: banexg.MarketSpot, Accounts: []string{"acc-b"}}, venueB, venueB)
	} else {
		markets.AddMarket(&exgmarket.MarketCtx{Label: "b", Type: banexg.MarketSpot}, venueB, nil)
	}
	symbols := ormCatalog.NewCatalog()
	if err := symbols.SetInstruments([]*orm.Instrument{
		{ID: 1, Scope: "venue-a", Kind: orm.KindSpot, Symbol: "AAA/USDT", Base: "AAA", Quote: "USDT"},
		{ID: 2, Scope: "venue-b", Kind: orm.KindSpot, Symbol: "BBB/USDT", Base: "BBB", Quote: "USDT"},
	}); err != nil {
		t.Fatal(err)
	}
	symbols.BindMarkets(markets)
	return markets, symbols
}

// Jobs are created per (policy, market, instrument, timeframe, account): a policy restricted by
// run_policy[].markets only gets the pairs of those markets, and an account bound to one venue never gets a job
// for an instrument of another venue.
func TestStratJobsArePerMarketAndAccount(t *testing.T) {
	const stratKey = "test_multi_market:jobs"
	strat.RegisterStrategy(stratKey, func(_ *config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{
			Spec: strat.Spec{
				WarmupNum:     1,
				RunTimeFrames: []string{"1h"},
			},
			Handlers: strat.Handlers{
				OnData: func(*strat.StratJob, *strat.DataEvent) {},
			},
		}
	})
	t.Cleanup(func() { strat.UnregisterStrategy(stratKey) })
	pairs := []string{"AAA/USDT", "BBB/USDT"}
	scores := map[int32]map[string]float64{1: {"1h": 1}, 2: {"1h": 1}}
	sids := map[string]int32{"AAA/USDT": 1, "BBB/USDT": 2}
	accounts := func() map[string]*config.AccountConfig {
		return map[string]*config.AccountConfig{"acc-a": {Venue: "venue-a"}, "acc-b": {Venue: "venue-b"}}
	}
	load := func(t *testing.T, policyMarkets []string) *engine.State {
		t.Helper()
		markets, symbols := twoMarketRuntimeForTest(t, true)
		coreState, _ := core.NewState(nil)
		t.Cleanup(coreState.Close)
		cfg := config.NewSpecWithDirs(&config.Config{
			RunTimeframes: []string{"1h"},
			Pairs:         pairs,
			Accounts:      accounts(),
			Policies:      []*config.RunPolicyConfig{{Name: stratKey, Markets: policyMarkets}},
		}, t.TempDir(), "")
		state := engine.NewStateWithEnv(&rtenv.Env{Core: coreState, Clock: btime.NewClockState(true, nil), Config: cfg, Symbols: symbols, Markets: markets})
		state.BindRuntimeAccounts(rtenv.NewAccountBook(accounts()))
		var instruments []*orm.Instrument
		for _, pair := range pairs {
			ins, err := symbols.Resolve(pair)
			if err != nil {
				t.Fatal(err)
			}
			instruments = append(instruments, ins)
		}
		if _, _, err := state.LoadJobs(instruments, scores, ormo.NewOrderState()); err != nil {
			t.Fatal(err)
		}
		return state
	}
	has := func(state *engine.State, account, pair string) bool {
		return state.LookupJob(account, strat.EnvKey{Sid: sids[pair], TF: "1h"}, stratKey) != nil
	}

	t.Run("policy restricted to market a", func(t *testing.T) {
		state := load(t, []string{"a"})
		if !has(state, "acc-a", "AAA/USDT") {
			t.Fatal("the account of market a has no job for its instrument")
		}
		for _, account := range []string{"acc-a", "acc-b"} {
			if has(state, account, "BBB/USDT") {
				t.Fatalf("%s got a job for a pair of market b, which the policy does not run on", account)
			}
		}
		if has(state, "acc-b", "AAA/USDT") {
			t.Fatal("an account bound to venue-b got a job for an instrument of venue-a")
		}
	})

	t.Run("policy on every market", func(t *testing.T) {
		state := load(t, nil)
		if !has(state, "acc-a", "AAA/USDT") || !has(state, "acc-b", "BBB/USDT") {
			t.Fatal("each account must get the job of its own market's instrument")
		}
		if has(state, "acc-a", "BBB/USDT") || has(state, "acc-b", "AAA/USDT") {
			t.Fatal("an account got a job for an instrument of a venue it is not bound to")
		}
	})
}

// A data-only market (no broker) can be read and simulated, but every path that needs its trading venue returns
// the typed not-supported error instead of dereferencing a missing exchange.
func TestDataOnlyMarketLiveOrderPathIsNotSupported(t *testing.T) {
	markets, symbols := twoMarketRuntimeForTest(t, false)
	dataOnly, err := symbols.Resolve("BBB/USDT")
	if err != nil {
		t.Fatal(err)
	}
	if _, tradeErr := symbols.TradeExchange(dataOnly); !exgvenue.IsNotSupported(tradeErr) {
		t.Fatalf("trading venue of a data-only instrument = %v, want not supported", tradeErr)
	}
	if symbols.PaperExchange(dataOnly) == nil || symbols.SymbolExchange("BBB/USDT") == nil {
		t.Fatal("a data-only market must still serve data and simulated fills")
	}

	state := core.NewStateWith(core.WithEnv(core.EnvProd), core.WithMode(core.ModeLive), core.WithEnv(core.EnvProd))
	deps := &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: state, Clock: btime.NewClockState(false, nil), Config: config.NewSpecWithDirs(&config.Config{}, t.TempDir(), ""), Symbols: symbols, Markets: markets},

		Market: marketstate.NewMarketState(),

		Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"acc-b": {Venue: "venue-b", Prod: &config.ApiSecretConfig{APIKey: "abcdef"}}}),
	}
	// the account of the data-only market has no trading venue
	if _, exgErr := markets.AccountExchange("acc-b"); !exgvenue.IsNotSupported(exgErr) {
		t.Fatalf("account venue = %v, want not supported", exgErr)
	}
	wallets := accountpkg.NewVenueBalances("acc-b")
	biz.BindWalletOf(wallets, deps)
	if _, syncErr := wallets.SyncBalancesWith(nil); !exgvenue.IsNotSupported(syncErr) {
		t.Fatalf("balance sync on a data-only market = %v, want not supported", syncErr)
	}
	if refreshErr := wallets.RefreshIfStale(1); !exgvenue.IsNotSupported(refreshErr) {
		t.Fatalf("stale-balance refresh on a data-only market = %v, want not supported", refreshErr)
	}
	if _, setErr := dataio.NewExgOrderSet(deps, "acc-b", "", ""); !exgvenue.IsNotSupported(setErr) {
		t.Fatalf("venue order download on a data-only market = %v, want not supported", setErr)
	}

	// the order manager of that account still resolves the venue rules of each instrument by its market
	mgr := &orders.SimBroker{EntryGate: orders.EntryGate{Account: "acc-b"}}
	mgr.BindRuntimeDeps(deps)
	insBBB, _ := symbols.Resolve("BBB/USDT")
	insAAA, _ := symbols.Resolve("AAA/USDT")
	if got := exgvenue.VenueID(mgr.ExchangeFor(insBBB)); got != "venue-b" {
		t.Fatalf("rules venue of BBB/USDT = %q, want venue-b", got)
	}
	if got := exgvenue.VenueID(mgr.ExchangeFor(insAAA)); got != "venue-a" {
		t.Fatalf("rules venue of AAA/USDT = %q, want venue-a", got)
	}
	if mgr.ExchangeFor(&orm.Instrument{ID: 99, Scope: "nowhere", Symbol: "UNKNOWN/USDT"}) != nil {
		t.Fatal("a symbol no market lists must not be given a venue in a multi-market runtime")
	}
	// a real account has no simulated ledger: its money is the venue's
	if mgr.Ledger() != nil {
		t.Fatal("a real account must not be given a simulated ledger")
	}
	if _, _, ledgerErr := mgr.LedgerInst(&ormo.InOutOrder{IOrder: &ormo.IOrder{Symbol: "UNKNOWN/USDT"}}); ledgerErr == nil {
		t.Fatal("an order of a real account must not be booked in a simulated ledger")
	}
}

// noMarginVenue names a venue whose adapter has no maintenance-margin model.
type noMarginVenue struct {
	banexg.BanExchange
	calls int
}

func (*noMarginVenue) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "no-margin", MarketType: banexg.MarketLinear}
}

func (v *noMarginVenue) CalcMaintMargin(string, float64) (float64, *errs.Error) {
	v.calls++
	return 0, exgvenue.NotSupported(v, "maintenance margin")
}

// The contract model of a wallet follows the markets its account trades, not one runtime-wide flag.
func TestWalletContractModelFollowsAccountMarkets(t *testing.T) {
	spot, perp := venueForTest("venue-spot"), &noMarginVenue{}
	markets := &exgmarket.Markets{}
	markets.AddMarket(&exgmarket.MarketCtx{Label: "perp", Type: banexg.MarketLinear, Accounts: []string{"acc-perp"}}, perp, perp)
	markets.AddMarket(&exgmarket.MarketCtx{Label: "spot", Type: banexg.MarketSpot, Accounts: []string{"acc-spot"}}, spot, spot)
	for account, want := range map[string]bool{"acc-perp": true, "acc-spot": false, "unbound": true} {
		wallets := accountpkg.NewVenueBalances(account)
		biz.BindWalletOf(wallets, &biz.RuntimeDeps{
			Env: &rtenv.Env{Markets: markets},
		})
		if got := wallets.ContractMarket(); got != want {
			t.Fatalf("contract model of %s = %v, want %v", account, got, want)
		}
	}
}

// One symbol listed by two markets is two instruments: its jobs, orders, prices and bans never share a key.
func TestSameSymbolInTwoMarketsKeepsStateApart(t *testing.T) {
	const stratKey = "test_multi_market:same_symbol"
	const symbol = "AAA/USDT"
	strat.RegisterStrategy(stratKey, func(_ *config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{
			Spec: strat.Spec{
				WarmupNum:     1,
				RunTimeFrames: []string{"1h"},
			},
			Handlers: strat.Handlers{
				OnData: func(*strat.StratJob, *strat.DataEvent) {},
			},
		}
	})
	t.Cleanup(func() { strat.UnregisterStrategy(stratKey) })

	venueA, venueB := venueForTest("venue-a", symbol), venueForTest("venue-b", symbol)
	markets := &exgmarket.Markets{}
	accounts := map[string]*config.AccountConfig{"acc-a": {Venue: "venue-a"}, "acc-b": {Venue: "venue-b"}}
	markets.AddMarket(&exgmarket.MarketCtx{Label: "a", Type: banexg.MarketSpot, Accounts: []string{"acc-a"}}, venueA, venueA)
	markets.AddMarket(&exgmarket.MarketCtx{Label: "b", Type: banexg.MarketSpot, Accounts: []string{"acc-b"}}, venueB, venueB)
	symbols := ormCatalog.NewCatalog()
	insA := &orm.Instrument{ID: 1, Scope: "venue-a", Kind: orm.KindSpot, Symbol: symbol, Base: "AAA", Quote: "USDT"}
	insB := &orm.Instrument{ID: 2, Scope: "venue-b", Kind: orm.KindSpot, Symbol: symbol, Base: "AAA", Quote: "USDT"}
	if err := symbols.SetInstruments([]*orm.Instrument{insA, insB}); err != nil {
		t.Fatal(err)
	}
	symbols.BindMarkets(markets)

	// the bare symbol is ambiguous, the market label picks one
	if _, err := symbols.Lookup(symbol); err == nil || !strings.Contains(err.Error(), "symbol "+symbol+" is ambiguous: markets a, b; pass the market label") {
		t.Fatalf("bare symbol lookup = %v, want the ambiguity error", err)
	}
	if got, err := symbols.Lookup(symbol, "b"); err != nil || got.ID != insB.ID {
		t.Fatalf("lookup in market b = %+v, %v", got, err)
	}

	// jobs: one per instrument, each only for the account of its own market
	coreState, _ := core.NewState(nil)
	t.Cleanup(coreState.Close)
	cfg := config.NewSpecWithDirs(&config.Config{
		RunTimeframes: []string{"1h"}, Pairs: []string{"a@" + symbol, "b@" + symbol}, Accounts: accounts,
		Policies: []*config.RunPolicyConfig{{Name: stratKey}},
	}, t.TempDir(), "")
	state := engine.NewStateWithEnv(&rtenv.Env{Core: coreState, Clock: btime.NewClockState(true, nil), Config: cfg, Symbols: symbols, Markets: markets})
	state.BindRuntimeAccounts(rtenv.NewAccountBook(accounts))
	scores := map[int32]map[string]float64{insA.ID: {"1h": 1}, insB.ID: {"1h": 1}}
	if _, _, err := state.LoadJobs([]*orm.Instrument{insA, insB}, scores, ormo.NewOrderState()); err != nil {
		t.Fatal(err)
	}
	jobA, jobB := state.LookupJob("acc-a", strat.Key(insA, "1h"), stratKey), state.LookupJob("acc-b", strat.Key(insB, "1h"), stratKey)
	if jobA == nil || jobB == nil || jobA == jobB || jobA.Ins.ID != insA.ID || jobB.Ins.ID != insB.ID {
		t.Fatalf("jobs of the two markets = %v, %v", jobA, jobB)
	}
	if state.LookupJob("acc-a", strat.Key(insB, "1h"), stratKey) != nil || state.LookupJob("acc-b", strat.Key(insA, "1h"), stratKey) != nil {
		t.Fatal("an account got the job of the other market's instrument")
	}

	// orders: the same symbol, strategy, side and time are two orders by sid
	newOrder := func(ins *orm.Instrument) *ormo.InOutOrder {
		return &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1, Sid: int64(ins.ID), Symbol: symbol, Strategy: stratKey, EnterTag: "t", EnterAt: 1000}}
	}
	if odA, odB := newOrder(insA), newOrder(insB); odA.Key() == odB.Key() {
		t.Fatalf("orders of two markets share the key %q", odA.Key())
	}

	// prices: each instrument keeps its own bar price
	prices := marketstate.NewPriceState()
	prices.SetBarPriceAt(10_000, insA, 1.5)
	prices.SetBarPriceAt(10_000, insB, 2.5)
	if a, b := prices.GetLastBarPriceAt(insA.ID), prices.GetLastBarPriceAt(insB.ID); a != 1.5 || b != 2.5 {
		t.Fatalf("bar prices = %v, %v, want 1.5, 2.5", a, b)
	}

	// bans: banning one market's instrument leaves the other tradable
	mgr := &orders.SimBroker{EntryGate: orders.EntryGate{Account: "acc-a", RuntimeCore: coreState}, Backtest: coreState.IsBacktest()}
	coreState.SetPairBanUntil(insA.ID, 20_000)
	if !mgr.PairIsBanned(insA.ID, 10_000) || mgr.PairIsBanned(insB.ID, 10_000) {
		t.Fatal("a pair ban must apply to its own instrument only")
	}
}
