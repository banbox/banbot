package trader

// Harness of the back-test scenario tests (scenario_*_test.go).
//
// Every scenario runs through the real back-test path: a registered strategy issues EnterReq / ExitReq from
// its OnBar, the Trader feeds hand-made bars (orm.DataSeries with Values), SimBroker matches the working
// orders against the next bar and books every fill, fee and settlement event in the account ledger
// (AccountLedger over ledger.Book, driven by the instrument's rule.RuleSet). The expectations in the tests
// are computed by hand from the rule profiles (rule/profile/profiles/*.yml), not read back from the program.

import (
	"math"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/rule/profile"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

const (
	scnVenue = "simvenue"
	scnStrat = "scn:script"
)

// scnBar is one hand-made bar. A bar with only C set is flat (open = high = low = close).
type scnBar struct {
	Sym        int // index into scnSetup.Instruments
	At         string
	O, H, L, C float64
	Values     map[string]any // extension columns: limit_up, limit_down, settle, status ...
}

type scnSetup struct {
	// Profile is the rule profile of the "sim" market (markets.sim.profile). Empty = scnProfile of the traded
	// instruments: a market names its profile, nothing is guessed from the currency.
	Profile     string
	Instruments []*orm.Instrument
	// Calendars are registered under their ids before the instruments are published.
	Calendars map[string]*calendar.Calendar
	TZ        string // time zone of scnBar.At ("" = UTC)
	TF        string
	Market    string // banexg market type the fake venue serves
	Base      string
	Wallet    map[string]float64
	FxRates   map[string]float64
	Leverage  float64
	Stake     float64
	// Traded lists the instrument indexes the strategy runs on (nil = all).
	Traded []int
	// Strat runs a registered strategy (e.g. "examples:ma_cross") instead of the scripted one; its OnEvent and
	// OnOrderChange calls are also recorded in scnEnv.events / changes. Params are its run_policy params.
	Strat  string
	Params map[string]float64
	// Kinds are the instrument kinds the market lists ("" = the market type's own).
	Kinds []string
	// Rules are the market's own rule patches (`markets.<label>.rules`).
	Rules *config.MarketRules
	// FinLoader serves fundamentals to the strategies (engine.State.SetFinLoader).
	FinLoader series.FinLoadFunc
}

type scnEnv struct {
	t testing.TB
	// feedErrs, when set, receives the Trader's errors for a delivered series instead of failing the test (a runtime
	// that is torn down mid-bar, from another goroutine).
	feedErrs func(error)
	setup    scnSetup
	deps     *biz.RuntimeDeps
	wallets  *accountpkg.VenueBalances
	mgr      *orders.SimBroker
	trader   Trader
	loc      *time.Location
	tfMS     int64
	// script runs in the strategy's OnBar after every closed bar of a traded instrument.
	script func(s *strat.StratJob)
	// changes records the order-change callbacks the strategy received.
	changes []scnChange
	// events records what the strategy's OnEvent received.
	events []strat.Event
}

type scnChange struct {
	od   *ormo.InOutOrder
	kind int
}

var (
	scnRegister sync.Once
	scnCur      *scnEnv
)

type scnExchange struct {
	banexg.BanExchange
	market  string
	markets map[string]*banexg.Market
}

func (e *scnExchange) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: scnVenue, MarketType: e.market}
}

func (e *scnExchange) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	if m := e.markets[symbol]; m != nil {
		return m, nil
	}
	return nil, errs.NewMsg(core.ErrInvalidSymbol, "unknown symbol %s", symbol)
}

func (e *scnExchange) PrecPrice(_ *banexg.Market, p float64) (float64, *errs.Error) { return p, nil }

func (e *scnExchange) PrecAmount(_ *banexg.Market, a float64) (float64, *errs.Error) {
	return a, nil
}

func (e *scnExchange) PrecCost(_ *banexg.Market, c float64) (float64, *errs.Error) { return c, nil }

func scnTemplateCalendar(t testing.TB, tz string, sessions ...calendar.Template) *calendar.Calendar {
	t.Helper()
	cal, err := calendar.NewFromTemplates(calendar.TemplateSpec{TZ: tz, From: 20240101, To: 20241231, Sessions: sessions}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return cal
}

// newScenario builds the runtime of one scenario: catalog, calendars, fake venue, wallets, the local order
// manager and the trader, with one scripted strategy on the traded instruments.
func newScenario(t testing.TB, setup scnSetup) *scnEnv {
	t.Helper()
	scnRegister.Do(func() {
		strat.RegisterStrategy(scnStrat, func(_ *config.RunPolicyConfig) *strat.TradeStrat {
			return &strat.TradeStrat{
				Spec: strat.Spec{
					WarmupNum:     1,
					EachMaxLong:   10,
					EachMaxShort:  10,
					RunTimeFrames: nil,
				},
				Handlers: strat.Handlers{
					OnBar: func(s *strat.StratJob) {
						if scnCur != nil && scnCur.script != nil {
							scnCur.script(s)
						}
					},
					OnEvent: func(_ *strat.StratJob, evt *strat.Event) {
						if scnCur != nil {
							scnCur.events = append(scnCur.events, *evt)
						}
					},
					OnOrderChange: func(_ *strat.StratJob, od *ormo.InOutOrder, chgType int) {
						if scnCur != nil {
							scnCur.changes = append(scnCur.changes, scnChange{od: od, kind: chgType})
						}
					},
				},
			}
		})
	})
	env := &scnEnv{t: t, setup: setup, loc: time.UTC}
	stratName := scnStrat
	if setup.Strat != "" {
		stratName = scnWrapStrategy(t, setup.Strat)
	}
	if setup.TZ != "" {
		loc, err := time.LoadLocation(setup.TZ)
		if err != nil {
			t.Fatal(err)
		}
		env.loc = loc
	}
	tfSecs, tfErr := parseScnTF(setup.TF)
	if tfErr != nil {
		t.Fatal(tfErr)
	}
	env.tfMS = tfSecs * 1000
	if setup.Market == "" {
		setup.Market = banexg.MarketSpot
	}
	if setup.Leverage == 0 {
		setup.Leverage = 1
	}
	if setup.Stake == 0 {
		setup.Stake = 1000
	}

	coreState, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(coreState.Close)
	coreState.SetMode(core.ModeBacktest)
	coreState.SetMode(core.ModeBacktest)
	coreState.SetEnv(core.EnvDryRun)

	traded := setup.Traded
	if traded == nil {
		for i := range setup.Instruments {
			traded = append(traded, i)
		}
	}
	pairs := make([]string, 0, len(traded))
	for _, i := range traded {
		pairs = append(pairs, setup.Instruments[i].Symbol)
	}

	clock := btime.NewClockState(true, nil)

	symbols := ormCatalog.NewCatalogWithAllocatorForVenue(ormCatalog.NewSIDAllocator(), scnVenue)
	for id, cal := range setup.Calendars {
		symbols.Calendars().Set(id, cal)
	}
	markets := make(map[string]*banexg.Market, len(setup.Instruments))
	for i, ins := range setup.Instruments {
		ins.ID = int32(i + 1)
		ins.Scope = scnVenue
		if cacheErr := symbols.CacheChecked(ins); cacheErr != nil {
			t.Fatal(cacheErr)
		}
		symbols.Calendars().Bind(ins) // the job reads the session calendar through the instrument handle
		contract := ins.Kind != orm.KindSpot
		markets[ins.Symbol] = &banexg.Market{ID: ins.Symbol, Symbol: ins.Symbol, Base: ins.Base, Quote: ins.Quote, Settle: ins.Settle,
			Type: setup.Market, Spot: !contract, Contract: contract, Linear: contract && !ins.Inverse, Inverse: ins.Inverse,
			Swap: ins.Kind == orm.KindPerp, Future: ins.Kind == orm.KindFuture, Active: true, ContractSize: 1,
			Precision: &banexg.Precision{Amount: 1e-8, Price: 1e-8, ModeAmount: banexg.PrecModeTickSize, ModePrice: banexg.PrecModeTickSize},
			Limits:    banexg.MarketLimits{Amount: banexg.LimitRange{Min: 1e-8, Max: 1e12}, Cost: banexg.LimitRange{Min: 0, Max: 1e15}}}
	}
	base := exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: scnVenue, MarketType: setup.Market}, MarketStore: banexg.MarketStore{Markets: markets}})
	exchange := &scnExchange{BanExchange: base, market: setup.Market, markets: markets}

	account := &config.AccountConfig{Leverage: setup.Leverage, MaxOpenOrders: 60}
	cfgData := &config.Config{
		Name:          "scenario",
		Markets:       config.SingleMarket("sim", scnVenue, setup.Market),
		BaseCurrency:  setup.Base,
		FxRates:       setup.FxRates,
		StakeAmount:   setup.Stake,
		Leverage:      setup.Leverage,
		OpenVolRate:   1,
		MaxOpenOrders: 60,
		MaxSimulOpen:  60,
		WalletAmounts: setup.Wallet,
		Accounts:      map[string]*config.AccountConfig{"default": account},
		RunTimeframes: []string{setup.TF},
		Pairs:         pairs,
		Policies:      []*config.RunPolicyConfig{{Name: stratName, Params: setup.Params}},
	}
	cfg := config.NewSpecWithDirs(cfgData, t.TempDir(), "")
	set := &exgmarket.Markets{}
	simMarket := set.AddMarket(&exgmarket.MarketCtx{Label: "sim", Profile: scnProfile(setup), Type: setup.Market, Kinds: setup.Kinds, Accounts: []string{"default"}}, exchange, exchange)
	if setup.Rules != nil {
		rawClass, rawOwn := setup.Rules.Raw()
		class, own, ruleErr := profile.ParseMarketPatches("markets.sim.rules", rawClass, rawOwn)
		if ruleErr != nil {
			t.Fatal(ruleErr)
		}
		simMarket.SetRulePatches(class, own)
	}
	env.deps = &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: coreState, Clock: clock, Config: cfg, Symbols: symbols, Markets: set},

		Market:     marketstate.NewMarketState(),
		Batch:      engine.NewBatchState(),
		Strategies: engine.NewState(),
		Orders:     ormo.NewOrderState(),
		Trading:    biz.NewTradingState(),

		Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"default": account}),

		DefaultAccount: "default",
	}
	if bindErr := BindRuntimeDeps(env.deps); bindErr != nil {
		t.Fatal(bindErr)
	}
	if setup.FinLoader != nil {
		env.deps.Strategies.SetFinLoader(setup.FinLoader)
	}
	env.deps.Orders.SetTask("default", &ormo.BotTask{ID: 1})
	env.wallets = biz.InitFakeWallets(env.deps)
	orders.InitSimOrderMgr(env.deps, func(*ormo.InOutOrder, bool) {}, false)
	env.mgr = env.deps.Trading.OrderManager("default").(*orders.SimBroker)

	tfScores := make(map[int32]map[string]float64, len(pairs))
	var tradedIns []*orm.Instrument
	for _, i := range traded {
		tradedIns = append(tradedIns, setup.Instruments[i])
		tfScores[setup.Instruments[i].ID] = map[string]float64{setup.TF: 1}
	}
	coreState.SetPairs(sidsOf(tradedIns), nil)
	scnCur = env
	t.Cleanup(func() {
		if scnCur == env {
			scnCur = nil
		}
	})
	if _, _, loadErr := env.deps.Strategies.LoadJobs(tradedIns, tfScores, env.deps.Orders); loadErr != nil {
		t.Fatalf("load strategy jobs: %v", loadErr)
	}
	InitOdSubs(env.deps)
	trader, trErr := NewTrader(env.deps)
	if trErr != nil {
		t.Fatal(trErr)
	}
	env.trader = trader
	env.setup = setup
	return env
}

var scnWrapped sync.Map

// scnWrapStrategy registers a copy of a registered strategy whose OnEvent and OnOrderChange also record into
// the current scenario, and returns its name.
func scnWrapStrategy(t testing.TB, name string) string {
	t.Helper()
	wrapped := "scn:wrap:" + name
	if _, loaded := scnWrapped.LoadOrStore(wrapped, true); loaded {
		return wrapped
	}
	factory, ok := strat.GetStrategyFactory(name)
	if !ok {
		t.Fatalf("strategy %q is not registered", name)
	}
	strat.RegisterStrategy(wrapped, func(pol *config.RunPolicyConfig) *strat.TradeStrat {
		stg := factory(pol)
		onEvent, onChange := stg.OnEvent, stg.OnOrderChange
		stg.OnEvent = func(s *strat.StratJob, evt *strat.Event) {
			if scnCur != nil {
				scnCur.events = append(scnCur.events, *evt)
			}
			if onEvent != nil {
				onEvent(s, evt)
			}
		}
		stg.OnOrderChange = func(s *strat.StratJob, od *ormo.InOutOrder, chgType int) {
			if scnCur != nil {
				scnCur.changes = append(scnCur.changes, scnChange{od: od, kind: chgType})
			}
			if onChange != nil {
				onChange(s, od, chgType)
			}
		}
		return stg
	})
	return wrapped
}

func parseScnTF(tf string) (int64, error) {
	switch tf {
	case "1h":
		return 3600, nil
	case "1d":
		return 86400, nil
	case "15m":
		return 900, nil
	case "1m":
		return 60, nil
	}
	return 0, errs.NewMsg(core.ErrBadConfig, "scenario timeframe %q", tf)
}

// ms parses "2006-01-02 15:04" in the scenario's time zone.
func (e *scnEnv) ms(at string) int64 {
	e.t.Helper()
	v, err := time.ParseInLocation("2006-01-02 15:04", at, e.loc)
	if err != nil {
		e.t.Fatal(err)
	}
	return v.UnixMilli()
}

// feed delivers one closed bar: settlement events due at its start, matching of the working orders, the
// strategy's OnBar at its close.
func (e *scnEnv) feed(bar scnBar) {
	e.t.Helper()
	if bar.O == 0 {
		bar.O, bar.H, bar.L = bar.C, bar.C, bar.C
	}
	ins := e.setup.Instruments[bar.Sym]
	start := e.ms(bar.At)
	end := start + e.tfMS
	e.trader.SetTimeMS(end)
	evt := orm.NewDataSeriesFromKline(ins, e.setup.TF, &banexg.Kline{
		Time: start, Open: bar.O, High: bar.H, Low: bar.L, Close: bar.C, Volume: 1e9, Quote: bar.C * 1e9,
	}, nil, true, true)
	evt.EndMS = end
	evt.IsWarmUp = false
	for k, v := range bar.Values {
		evt.Values[k] = v
	}
	if err := e.trader.FeedDataSeries(evt); err != nil {
		e.t.Fatalf("feed %s@%s: %v", ins.Symbol, bar.At, err)
	}
}

// feedWith feeds a bar and runs do in the strategy's OnBar at its close.
func (e *scnEnv) feedWith(bar scnBar, do func(s *strat.StratJob)) {
	e.t.Helper()
	e.script = do
	e.feed(bar)
	e.script = nil
}

func (e *scnEnv) Ledger() *accountpkg.AccountLedger {
	e.t.Helper()
	l := e.wallets.Ledger()
	if l == nil {
		e.t.Fatal("simulated account has no ledger")
	}
	return l
}

// openOrders lists the open round-trip orders by id.
func (e *scnEnv) OpenOrders() []*ormo.InOutOrder {
	openMap, lock := e.deps.Orders.GetOpenODs("default")
	lock.Lock()
	defer lock.Unlock()
	list := make([]*ormo.InOutOrder, 0, len(openMap))
	for _, od := range openMap {
		list = append(list, od)
	}
	orders.SortOrdersByID(list)
	return list
}

func (e *scnEnv) history() []*ormo.InOutOrder {
	list := append([]*ormo.InOutOrder(nil), e.deps.Orders.HistoricalOrders()...)
	orders.SortOrdersByID(list)
	return list
}

// oneOpen returns the only open order.
func (e *scnEnv) oneOpen() *ormo.InOutOrder {
	e.t.Helper()
	list := e.OpenOrders()
	if len(list) != 1 {
		e.t.Fatalf("open orders = %d, want 1", len(list))
	}
	return list[0]
}

// cents asserts a money amount to the cent.
func scnCents(t *testing.T, name string, got, want float64) {
	t.Helper()
	if math.IsNaN(got) || math.Abs(got-want) > 0.005 {
		t.Errorf("%s = %.4f, want %.2f", name, got, want)
	}
}

// scnExact asserts a quantity or price within float noise.
func scnExact(t *testing.T, name string, got, want float64) {
	t.Helper()
	if math.IsNaN(got) || math.Abs(got-want) > 1e-9*math.Max(1, math.Abs(want)) {
		t.Errorf("%s = %v, want %v", name, got, want)
	}
}

func scnFees(t *testing.T, name string, got ormo.FeeItems, currency string, commission, tax, transfer, exchange, other float64) {
	t.Helper()
	if got.Currency != currency {
		t.Errorf("%s currency = %q, want %q", name, got.Currency, currency)
	}
	scnCents(t, name+" commission", got.Commission, commission)
	scnCents(t, name+" tax", got.Tax, tax)
	scnCents(t, name+" transfer", got.Transfer, transfer)
	scnCents(t, name+" exchange", got.Exchange, exchange)
	scnCents(t, name+" other", got.Other, other)
}

// cash is the settled and unsettled cash of a currency in the ledger.
func (e *scnEnv) cash(currency string) (available, unsettled, receivable float64) {
	c := e.Ledger().Book().Cash(currency)
	return c.Available.InexactFloat64(), c.UnsettledTotal().InexactFloat64(), c.Receivable.InexactFloat64()
}

// equity is the account value in the base currency; it fails the test when the value is unavailable.
func (e *scnEnv) Equity() float64 {
	e.t.Helper()
	v, err := e.wallets.Value()
	if err != nil || !v.Available {
		e.t.Fatalf("account value unavailable: err=%v missing rates=%v marks=%v", err, v.MissingRates, v.MissingMarks)
	}
	return v.Equity.InexactFloat64()
}

// scnProfile is the rule profile a scenario's "sim" market declares: setup.Profile, else the one its fixtures'
// instruments need. This table is a fixture convenience (the framework itself never maps currencies to profiles):
// a scenario with another profile sets scnSetup.Profile.
func scnProfile(setup scnSetup) string {
	if setup.Profile != "" {
		return setup.Profile
	}
	for _, ins := range setup.Instruments {
		switch ins.Asset {
		case banexg.AssetFuture:
			if ins.Quote == "USD" {
				return "us_future"
			}
			return "cn_future"
		case banexg.AssetStock, banexg.AssetETF, banexg.AssetIndex:
			switch ins.Quote {
			case "USD":
				return "us_stock"
			case "HKD":
				return "hk_stock"
			}
			return "cn_stock"
		}
	}
	return "" // crypto, forex, bond: the asset class names its profile (ormCatalog.DefaultRuleProfile)
}
