package trader

import (
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	datasource "github.com/banbox/banbot/data/source"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type nonComparableRuntimeExchange struct {
	banexg.BanExchange
	values []string
}

type panicInfoProjectionExchange struct{ banexg.BanExchange }

func (*panicInfoProjectionExchange) Info() *banexg.ExgInfo { panic("projection identity") }

func completeTraderDepsForTest(overrides *biz.RuntimeDeps) *biz.RuntimeDeps {
	if overrides.Core == nil {
		overrides.Core = &core.State{}
	}
	if overrides.Clock == nil {
		overrides.Clock = btime.NewClockState(false, nil)
	}
	if overrides.Market == nil {
		overrides.Market = marketstate.NewMarketState()
	}
	if overrides.Batch == nil {
		overrides.Batch = engine.NewBatchState()
	}
	if overrides.Strategies == nil {
		overrides.Strategies = engine.NewState()
	}
	if overrides.Orders == nil {
		overrides.Orders = ormo.NewOrderState()
	}
	if overrides.Trading == nil {
		overrides.Trading = biz.NewTradingState()
	}
	if overrides.Config == nil {
		overrides.Config = config.NewSpec(&config.Config{Accounts: map[string]*config.AccountConfig{"default": {}}})
	}
	if overrides.Accounts == nil {
		overrides.Accounts = rtenv.NewAccountBook(overrides.Config.View().Accounts)
	}
	if overrides.Accounts.Len() == 0 {
		overrides.Accounts = rtenv.NewAccountBook(map[string]*config.AccountConfig{"default": {}})
	}
	if overrides.Symbols == nil {
		overrides.Symbols = ormCatalog.NewCatalog()
	}
	if overrides.DefaultAccount == "" {
		overrides.DefaultAccount = "default"
	}
	if overrides.Markets.Len() == 0 {
		overrides.Markets = exgmarket.MarketsOf(exgvenue.AsBanExchange(&banexg.Exchange{}))
	}
	if overrides.Data == nil {
		overrides.Data = data.NewRuntimeDeps(overrides.Env, overrides.Market, overrides.Strategies, overrides.Catalog, overrides.Dump, overrides.Callbacks)
	}
	if err := BindRuntimeDeps(overrides); err != nil {
		panic(err)
	}
	return overrides
}

func newCompleteTraderForTest(t testing.TB, overrides *biz.RuntimeDeps) Trader {
	t.Helper()
	trader, err := NewTrader(completeTraderDepsForTest(overrides))
	if err != nil {
		t.Fatal(err)
	}
	return trader
}

type runtimeDepsCallbackStub struct{}

func (runtimeDepsCallbackStub) EnterCallback() bool { return true }

func (runtimeDepsCallbackStub) LeaveCallback() {}

func TestRuntimeDepsDataProjectionRetainsAllDataDependencies(t *testing.T) {
	wantRuntimeFields := []string{
		// Shared execution/legacy bridge are account services. Data providers
		// receive market/clock/callback dependencies, never trading authority.
		"ExecBinding",
		"Env", "Data", "Market", "Batch", "Strategies", "Orders", "Trading", "Accounts",
		"Catalog", "Callbacks",
		// CorpActions feeds the account ledger's ex-date catch-up (corpCatchup): an account-service dependency, not
		// a data-provider one (providers read corporate actions through Storage).
		"CorpActions", "Scheduler", "Notifications", "ScriptCommands", "NotificationTester",
		"Dump", "DefaultAccount",
		// Forker derives runtimes (Runtime.Fork): an assembly capability, not a data dependency.
		"Forker",
	}
	if got := structFieldNames(reflect.TypeOf(biz.RuntimeDeps{})); !reflect.DeepEqual(got, wantRuntimeFields) {
		t.Fatalf("RuntimeDeps fields = %v, want %v; classify every added dependency in each narrow projection", got, wantRuntimeFields)
	}
	wantDataFields := []string{
		// Generation preparation sets these only on an isolated provider copy.
		"SubscriptionContext", "IsolatedSubscriptions",
		"Env", "Market", "Strategies", "Catalog", "Dump",
		"Callbacks", "Exchange",
		// scopes and limitGaps are the provider's own shared state: created by the data package for the root
		// dependencies and shared by its market views, never supplied by the runtime projection.
		// barCache is the trial runner's optional history window cache (data.RuntimeDeps.SetBarCache).
		"scopes", "limitGaps", "barCache", "IdentityErr", "ExchangeName", "MarketType",
	}
	if got := structFieldNames(reflect.TypeOf(data.RuntimeDeps{})); !reflect.DeepEqual(got, wantDataFields) {
		t.Fatalf("data.RuntimeDeps fields = %v, want %v; update RuntimeDeps.DataDeps for every added field", got, wantDataFields)
	}
	coreState := &core.State{}
	clock := btime.NewClockState(false, nil)
	snapshot := config.NewSpec(&config.Config{})
	market := marketstate.NewMarketState()
	symbols := ormCatalog.NewCatalog()
	storage := &ormStorage.Storage{}
	strategies := engine.NewState()
	catalog := datasource.NewDataSourceCatalog()
	dump := &orm.DumpSink{}
	callbacks := runtimeDepsCallbackStub{}
	exchange := exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "runtime-exchange", MarketType: banexg.MarketSpot}})
	deps := &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: coreState, Clock: clock, Config: snapshot, Symbols: symbols, Storage: storage, Markets: marketsTyped(exchange, banexg.MarketSpot)},

		ExecBinding: biz.HubExec(&biz.HubOrderBridgeConfig{}, nil),
		Market:      market,
		Strategies:  strategies, Catalog: catalog, Dump: dump, Callbacks: callbacks,
	}
	deps.Data = data.NewRuntimeDeps(deps.Env, market, strategies, catalog, dump, callbacks)
	projected := deps.DataDeps()
	if projected.Env != deps.Env {
		t.Fatal("data deps do not share the runtime Env")
	}
	if projected.SubscriptionContext != nil || projected.IsolatedSubscriptions {
		t.Fatal("ordinary dependency projection inherited candidate lifecycle state")
	}
	if projected.Core != coreState || projected.Clock != clock || projected.Config != snapshot ||
		projected.Market != market || projected.Symbols != symbols || projected.Storage != storage ||
		projected.Strategies != strategies || projected.Catalog != catalog || projected.Dump != dump ||
		projected.Callbacks != callbacks || projected.Markets != deps.Markets ||
		projected.ForMarket(deps.Markets.First()).Exchange != exchange {
		t.Fatalf("data dependency projection dropped a sentinel: %#v", projected)
	}
	// the identity of the data view is that of the runtime's only market
	if name, market, err := projected.ResolveIdentity(); err != nil || name != "runtime-exchange" || market != banexg.MarketSpot {
		t.Fatalf("data identity = %q/%q (%v), want runtime-exchange/spot", name, market, err)
	}
}

func TestRuntimeDepsDataProjectionPreservesIdentityFailures(t *testing.T) {
	projected := data.NewRuntimeDeps(&rtenv.Env{Markets: exgmarket.MarketsOf(&panicInfoProjectionExchange{})}, nil, nil, nil, nil, nil)
	// the adapter failure surfaces where the identity is asked for, never as an empty identity
	if _, _, err := projected.ResolveIdentity(); err == nil || !strings.Contains(err.Error(), "projection identity") {
		t.Fatalf("identity error = %v, want adapter panic", err)
	}
}

func structFieldNames(typ reflect.Type) []string {
	fields := make([]string, typ.NumField())
	for index := range fields {
		fields[index] = typ.Field(index).Name
	}
	return fields
}

func TestBindRuntimeDepsDoesNotLeaveStrategyHalfBound(t *testing.T) {
	strategies := engine.NewState()
	orders := ormo.NewOrderState()
	first := completeTraderDepsForTest(&biz.RuntimeDeps{
		Env: &rtenv.Env{},
	})
	second := completeTraderDepsForTest(&biz.RuntimeDeps{
		Env: &rtenv.Env{},
	})
	first.Strategies, first.Orders = strategies, orders
	second.Strategies, second.Orders = strategies, orders

	if !orders.BindRuntimeOnce(second.Core, second.Clock, second.Market.Prices, nil, second.ConfigView()) {
		t.Fatal("failed to prepare order state owned by the second runtime")
	}
	if err := BindRuntimeDeps(first); err == nil || !strings.Contains(err.Error(), "order state") {
		t.Fatalf("first bind error = %v, want foreign order state", err)
	}
	if !strategies.CanBindRuntime(second.Env, second.Accounts, orders) {
		t.Fatal("failed bind left the shared strategy state claimed")
	}
	if err := BindRuntimeDeps(second); err != nil {
		t.Fatalf("second runtime could not claim untouched strategy state: %v", err)
	}
}

func TestNewTraderWithRuntimeDepsBindsRootOwnedAccounts(t *testing.T) {
	source := map[string]*config.AccountConfig{
		"runtime": {
			StakeRate: 1.5,
			RPCChannels: []map[string]interface{}{{
				"options": map[string]interface{}{"format": "compact"},
			}},
			APIServer: &config.AccPwdRole{Pwd: "password", Role: "admin"},
			Venue:     "runtime-exchange", Prod: &config.ApiSecretConfig{APIKey: "key"},
		},
	}
	book := rtenv.NewAccountBook(source)
	book.SetStakePctAmt("runtime", 73)
	trader := newCompleteTraderForTest(t, &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithEnv(core.EnvProd), core.WithMode(core.ModeLive))},

		Accounts: book,
	})
	owned := trader.RuntimeDependencies().AccountConfigs()
	if owned == nil || owned["runtime"] == nil {
		t.Fatalf("runtime accounts = %#v", owned)
	}
	if owned["runtime"] != source["runtime"] {
		t.Fatal("trader did not retain the runtime-root account config")
	}
	if got := trader.RuntimeDependencies().Accounts.StakePctAmt("runtime"); got != 73 {
		t.Fatalf("runtime StakePctAmt = %v, want 73", got)
	}
	book.SetStakePctAmt("runtime", 11)
	if got := trader.RuntimeDependencies().Accounts.StakePctAmt("runtime"); got != 11 {
		t.Fatal("trader did not share root-owned execution state")
	}
}

func TestNewTraderWithRuntimeDepsOwnsAccountsForWalletUpdates(t *testing.T) {
	makeTrader := func(account string, balance float64) (Trader, *accountpkg.VenueBalances) {
		trader := newCompleteTraderForTest(t, &biz.RuntimeDeps{
			Env: &rtenv.Env{Core: core.NewStateWith(core.WithEnv(core.EnvProd), core.WithMode(core.ModeLive)), Config: config.NewSpec(&config.Config{StakePct: 100, Accounts: map[string]*config.AccountConfig{account: {}}})},

			Accounts:       rtenv.NewAccountBook(map[string]*config.AccountConfig{account: {}}),
			DefaultAccount: account,
		})
		deps := trader.RuntimeDependencies()
		wallet := deps.Trading.Wallet(account)
		wallet.Items["USDT"] = &accountpkg.ItemWallet{Coin: "USDT", Available: balance}
		biz.BindWalletOf(wallet, deps)
		return trader, wallet
	}

	first, firstWallet := makeTrader("first", 1_000)
	second, secondWallet := makeTrader("second", 2_000)
	firstDeps, secondDeps := first.RuntimeDependencies(), second.RuntimeDependencies()
	if firstDeps.Accounts == nil || secondDeps.Accounts == nil {
		t.Fatal("explicit runtimes must own an account lock")
	}
	if firstWallet.RuntimeAccounts.Get("first") != firstDeps.Accounts.Get("first") ||
		secondWallet.RuntimeAccounts.Get("second") != secondDeps.Accounts.Get("second") {
		t.Fatal("wallet did not bind the trader-owned account state")
	}

	firstWallet.TryUpdateStakePctAmt()
	secondWallet.TryUpdateStakePctAmt()
	if got := firstDeps.Accounts.StakePctAmt("first"); got != 1_000 {
		t.Fatalf("first runtime stake amount = %v, want 1000", got)
	}
	if got := secondDeps.Accounts.StakePctAmt("second"); got != 2_000 {
		t.Fatalf("second runtime stake amount = %v, want 2000", got)
	}
	if secondDeps.Accounts.Get("first") != nil || firstDeps.Accounts.Get("second") != nil {
		t.Fatalf("runtime accounts crossed instances: first=%v second=%v", firstDeps.Accounts.Map(), secondDeps.Accounts.Map())
	}
}

func TestRefreshPairsWithRuntimeDepsRejectsIncompleteDeps(t *testing.T) {
	symbols := ormCatalog.NewCatalogForVenue("runtime")
	state, stateErr := core.NewState(nil)
	if stateErr != nil {
		t.Fatal(stateErr)
	}
	state.SetPairs([]int32{77}, nil)

	for name, deps := range map[string]*biz.RuntimeDeps{
		"nil deps": nil,
		"symbol-only": {
			Env: &rtenv.Env{Core: state, Symbols: symbols},
		},
	} {
		_, _, err := RefreshPairs(deps, false, 100, nil)
		if err == nil || err.Code != core.ErrBadConfig {
			t.Fatalf("%s pair refresh error = %v, want ErrBadConfig", name, err)
		}
	}
	if _, err := RefreshJobs(nil, symbols, nil, nil, false, nil); err == nil {
		t.Fatal("job refresh without runtime dependencies was accepted")
	}
	if len(state.AdmissionPairs()) != 1 || state.AdmissionPairs()[0] != 77 || !state.PairEnabled(77) {
		t.Fatalf("runtime pair state changed on rejected refresh: %v", state.AdmissionPairs())
	}
}

func TestNewTraderWithRuntimeDepsToleratesNonComparableBoundExchange(t *testing.T) {
	exchange := nonComparableRuntimeExchange{values: []string{"runtime"}}
	deps := &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: &core.State{}, Clock: btime.NewClockState(false, nil), Config: config.NewSpec(&config.Config{Accounts: map[string]*config.AccountConfig{"default": {}}}), Symbols: ormCatalog.NewCatalog(), Markets: exgmarket.MarketsOf(exchange)},

		Market:     marketstate.NewMarketState(),
		Batch:      engine.NewBatchState(),
		Strategies: engine.NewState(),
		Orders:     ormo.NewOrderState(),
		Trading:    biz.NewTradingState(),

		Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"default": {}}),

		DefaultAccount: "default",
	}
	if err := BindRuntimeDeps(deps); err != nil {
		t.Fatal(err)
	}
	// The runtime is identified by its market set, never by comparing adapters: a non-comparable adapter value
	// neither panics nor breaks the binding check.
	if _, err := NewTrader(deps); err != nil {
		t.Fatalf("non-comparable exchange bind error = %v", err)
	}
}

func TestBindRuntimeDepsClaimsSharedStateOnce(t *testing.T) {
	strategies := engine.NewState()
	orders := ormo.NewOrderState()
	makeDeps := func(exchange banexg.BanExchange) *biz.RuntimeDeps {
		return &biz.RuntimeDeps{
			Env: &rtenv.Env{Core: &core.State{}, Clock: btime.NewClockState(false, nil), Config: config.NewSpec(&config.Config{Accounts: map[string]*config.AccountConfig{"default": {}}}), Symbols: ormCatalog.NewCatalog(), Markets: exgmarket.MarketsOf(exchange)},

			Market:     marketstate.NewMarketState(),
			Batch:      engine.NewBatchState(),
			Strategies: strategies,
			Orders:     orders,
			Trading:    biz.NewTradingState(),

			Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"default": {}}),

			DefaultAccount: "default",
		}
	}
	first := makeDeps(exgvenue.AsBanExchange(&banexg.Exchange{}))
	second := makeDeps(exgvenue.AsBanExchange(&banexg.Exchange{}))
	results := make(chan *errs.Error, 2)
	go func() { results <- BindRuntimeDeps(first) }()
	go func() { results <- BindRuntimeDeps(second) }()
	successes := 0
	for range 2 {
		if err := <-results; err == nil {
			successes++
		}
	}
	if successes != 1 {
		t.Fatalf("shared state bind successes = %d, want 1", successes)
	}
}

// A trader without a strategy state is rejected; jobs registered in another
// runtime's state are never dispatched through it.
func TestTraderWithoutStrategyStateDispatchesNoJobs(t *testing.T) {
	oldAccounts := testAccounts
	testAccounts = map[string]*config.AccountConfig{config.DefAcc: {}}
	t.Cleanup(func() { testAccounts = oldAccounts })
	called := 0
	other := engine.NewState()
	other.SetInfoJobMap(config.DefAcc, series.DataSubKey("macro", 1, "1d"), &strat.StratJob{
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnData: func(*strat.StratJob, *strat.DataEvent) { called++ },
			},
		},
	})

	trader := Trader{runtime: &biz.RuntimeDeps{
		Env:        &rtenv.Env{},
		Strategies: nil}}
	err := trader.feedDataOnlySeries(
		&orm.DataSeries{Source: "macro", Sid: 1, TimeFrame: "1d"},
		&orm.Instrument{ID: 1, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
	)
	if err == nil {
		t.Fatal("explicit trader with missing strategy state was not rejected")
	}
	if called != 0 {
		t.Fatalf("trader dispatched %d callbacks of another runtime", called)
	}
}
