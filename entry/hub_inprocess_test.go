package entry

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ords "github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/config"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// inprocExchange is the fake broker behind both the robot's public session and the Hub's account venue: a book
// that never moves (bid = ask = 100), market orders that fill at once, and the depth/verification capabilities the
// Hub's market stream and the production transport ask for.
type inprocExchange struct {
	*automaticMixedLiveExchange
	spot bool // a spot session (market ASSET2/USD) instead of the linear one (ASSET1/USD:USD)
	// venueID, symbol and quote make a spot session of another venue whose one market (symbol, `ASSET3/EUR`) is quoted
	// in another currency; all empty = the binance fakes above
	venueID, symbol, quote string
}

// newInprocQuoted is a spot session of venueID that lists the one market symbol, quoted (and settled) in quote.
func newInprocQuoted(venueID, symbol, quote string) *inprocExchange {
	e := newInprocExchangeOf(true)
	e.venueID, e.symbol, e.quote = venueID, symbol, quote
	e.prices[symbol] = 100
	return e
}

func newInprocExchange() *inprocExchange { return newInprocExchangeOf(false) }

func newInprocExchangeOf(spot bool) *inprocExchange {
	return &inprocExchange{automaticMixedLiveExchange: &automaticMixedLiveExchange{legacyEntryExchange: legacyEntryExchange{liveEntryExchange: liveEntryExchange{trades: make(chan *banexg.MyTrade)}, positions: map[string]float64{}, orders: map[string]*banexg.Order{}, prices: map[string]float64{"ASSET1/USD:USD": 100, "ASSET2/USD": 100}, books: map[string]int{}, cash: 1000}}, spot: spot}
}

func (e *inprocExchange) SetNetDisable(bool) {}
func (e *inprocExchange) WatchOrderBooks(_ []string, _ int, params map[string]interface{}) (chan *banexg.OrderBook, *errs.Error) {
	ctx, _ := params[banexg.ParamContext].(context.Context)
	ch := make(chan *banexg.OrderBook)
	go func() {
		if ctx != nil {
			<-ctx.Done()
		}
		close(ch)
	}()
	return ch, nil
}
func (e *inprocExchange) UnWatchOrderBooks([]string, map[string]interface{}) *errs.Error { return nil }

// inprocRun is one plain `trade` run: the robot's session and the Hub host's session are fixtures over the same fake
// broker; everything between them is the production code (runLive, the in-process Hub host, serveHub).
type inprocRun struct {
	t        *testing.T
	spec     *config.Spec
	dataDir  string
	exchange *inprocExchange // the linear session; spot is the spot session of the same venue
	spot     *inprocExchange
	byName   map[string]banexg.Venue // a fake per venue id, where a layout names venues the market type cannot tell apart
	strategy string
	filled   atomic.Bool
	bars     atomic.Int32
	// want is the number of (account, instrument) jobs whose entry must fill before the run counts as done
	want int
	// noEntry stops the run's strategy from entering on its own (it only carries orders of rules).
	noEntry atomic.Bool
	jobs    sync.Map // "<account> <symbol>" -> *inprocJob
	fills   atomic.Int32
}

type inprocJob struct {
	bars   atomic.Int32
	filled atomic.Bool
}

// inprocLayout is the market and account part of the run's configuration.
type inprocLayout struct {
	markets, accounts, pairs string
	want                     int
	// wallet is the wallet_amounts of the run ("" = {USD: 1000}); fx the fx_rates ("" = none)
	wallet, fx string
	// policies are the run_policy entries, %[1]s being the strategy ("" = one plain entry)
	policies string
}

var inprocSingle = inprocLayout{markets: "{crypto: {venue: binance, type: linear}}", accounts: "{default: {}}", pairs: "['ASSET1/USD:USD']", want: 1}

// venueFor is the fake broker of a venue session: the market type of the session picks its fake.
func (r *inprocRun) venueFor(name string, options map[string]interface{}) banexg.Venue {
	if fake := r.byName[name]; fake != nil {
		return fake
	}
	if kind, _ := options[banexg.OptMarketType].(string); kind == banexg.MarketSpot {
		return r.spot
	}
	return r.exchange
}

func newInprocRun(t *testing.T, env, extra string) *inprocRun {
	return newInprocRunOf(t, env, extra, inprocSingle)
}

func newInprocRunOf(t *testing.T, env, extra string, layout inprocLayout) *inprocRun {
	t.Helper()
	// the instrument master, the symbol catalog and the market data session are the production ones over a
	// private TimescaleDB database (BANBOT_TEST_PG_URL); only the broker SDK and the bar source are fixtures
	var backend e2eBackend
	for _, b := range e2eBackends(t) {
		if b.DBType == "timescale" {
			backend = b
		}
	}
	if backend.URL == "" {
		t.Skip("set BANBOT_TEST_PG_URL to run the in-process Hub end-to-end tests")
	}
	backend, dataDir := e2eIsolate(t, backend, fmt.Sprintf("inproc%d", time.Now().UnixNano()%1_000_000_000))
	suffix := time.Now().UnixNano()
	r := &inprocRun{t: t, exchange: newInprocExchange(), spot: newInprocExchangeOf(true), strategy: fmt.Sprintf("inproc-ts-%d", suffix), want: layout.want}
	source := fmt.Sprintf("inproc_source_%d", suffix)
	if layout.wallet == "" {
		layout.wallet = "{USD: 1000}"
	}
	if layout.fx != "" {
		extra += "fx_rates: " + layout.fx + "\n"
	}
	body := "env: " + env + "\nmarkets: " + layout.markets + "\nbase_currency: USD\npairs: " + layout.pairs + "\nwallet_amounts: " + layout.wallet + "\naccounts: " + layout.accounts + "\ndatabase:\n  url: " + strconv.Quote(backend.URL) + "\n  db_type: timescale\n  auto_create: true\n  migrate: true\n" + extra +
		"run_policy:\n" + fmt.Sprintf(cmp.Or(layout.policies, "  - name: %[1]s\n    run_timeframes: [1m]\n"), r.strategy)
	spec, err := config.LoadSpec(liveLoad(&config.LoadOptions{NoDefault: true, DataDir: dataDir, ConfigData: body}), false)
	if err != nil {
		t.Fatal(err)
	}
	r.spec, r.dataDir = spec, dataDir
	strat.RegisterStrategy(r.strategy, func(*config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{
			Spec: strat.Spec{RunTimeFrames: []string{"1m"}, WarmupNum: 1},
			Handlers: strat.Handlers{
				OnDataSubs: func(job *strat.StratJob) []*series.DataSub {
					return []*series.DataSub{{Source: source, TimeFrame: "event", Ins: job.Ins, Fields: []string{"close"}}}
				},
				OnData: func(job *strat.StratJob, event *strat.DataEvent) {
					if event.IsWarmUp {
						return
					}
					r.bars.Add(1)
					known, _ := r.jobs.LoadOrStore(job.Account+" "+job.Ins.Symbol, &inprocJob{})
					one := known.(*inprocJob)
					if one.bars.Add(1) == 1 && !r.noEntry.Load() {
						if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "inproc", Amount: 1}); err != nil {
							t.Error(err)
						}
					} else {
						for _, od := range job.Orders().List(strat.Long) {
							if od.Enter != nil && od.Enter.Filled >= 1 && od.Enter.Status >= ormo.OdStatusClosed && one.filled.CompareAndSwap(false, true) {
								if int(r.fills.Add(1)) >= r.want {
									r.filled.Store(true)
								}
							}
						}
					}
					// once every entry has filled the run is being stopped: the Hub closing under a late bar is not a failure
					if _, _, err := ords.ProcessJobOrders(job); err != nil && !r.filled.Load() {
						t.Error(err)
					}
				},
			},
		}
	})
	t.Cleanup(func() { engine.UnregisterStrategy(r.strategy) })
	// a bar every 30ms until the run ends: the strategy enters on the first and watches its order on the next
	if err := datasource.RegisterDataSourceFactory(source, func() datasource.DataSource {
		return &legacyEntrySource{liveEntrySource: liveEntrySource{name: source}, run: func(ctx context.Context, subs []*series.DataSub, sink datasource.DataSink) error {
			if len(subs) == 0 {
				return errors.New("no subscriptions")
			}
			at := (time.Now().UnixMilli()/100 - 2) * 100
			for i := 0; ; i++ {
				for _, sub := range subs {
					if err := sink.Emit(sub, []*orm.DataRecord{{Sid: sub.Ins.ID, TimeMS: at, EndMS: at, Closed: true, Values: map[string]any{"close": 100.0}}}); err != nil {
						return err
					}
				}
				at += 100
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(30 * time.Millisecond):
				}
			}
		}}
	}); err != nil {
		t.Fatal(err)
	}
	return r
}

// session opens one participant of the run (the robot, the Hub host) the way `trade` and `hub` do, over the fake broker.
func (r *inprocRun) session(parent context.Context, spec *config.Spec) (*explicitEntrySession, *config.Spec, *errs.Error) {
	session, snapshot, err := openExplicitEntrySessionFromSpecContext(parent, Process{NetOff: true}, spec, "inproc")
	if err != nil {
		return nil, nil, err
	}
	session.newVenue = func(name string, options map[string]interface{}) (banexg.Venue, *errs.Error) {
		return r.venueFor(name, options), nil
	}
	session.hooks = LaunchHooks{Verify: skipAccountVerify}
	return session, snapshot, nil
}

func (r *inprocRun) env() *LiveEnv {
	r.t.Helper()
	live := timeSeriesEngine{}
	plan, err := live.Plan(r.spec, CommandTrade)
	if err != nil {
		r.t.Fatal(err)
	}
	return &LiveEnv{Spec: r.spec, Plan: plan, engine: live, openRobot: r.session, hubSeams: &inProcessHubSeams{
		Session: r.session,
		Venue: func(name string, options map[string]interface{}) (banexg.Venue, *errs.Error) {
			return r.venueFor(name, options), nil
		},
	}}
}

// waitFilled runs the plain trade until the strategy sees its entry filled, then stops it and returns its result.
// inprocStartup bounds the start of a run: it creates a database schema, which takes tens of seconds on a loaded
// host. The waits of a test are for what a running robot does, and start when its data flows.
const inprocStartup = 4 * time.Minute

func (r *inprocRun) runUntilFilled(env *LiveEnv) error {
	ctx, cancel := context.WithTimeout(context.Background(), inprocStartup+90*time.Second)
	defer cancel()
	done := make(chan error, 1)
	before := r.bars.Load()
	go func() { done <- runLive(ctx, env) }()
	deadline, started := time.After(inprocStartup), false
	for !r.filled.Load() {
		if !started && r.bars.Load() > before {
			deadline, started = time.After(60*time.Second), true
		}
		select {
		case err := <-done:
			return fmt.Errorf("the run ended before the order filled: %w", err)
		case <-deadline:
			cancel()
			<-done
			return fmt.Errorf("no fill: bars=%d, data flowing: %v", r.bars.Load(), started)
		case <-time.After(10 * time.Millisecond):
		}
	}
	cancel()
	select {
	case err := <-done:
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	case <-time.After(60 * time.Second):
		return errors.New("the run did not shut down")
	}
}

// A plain dry_run config (no execution declaration, no hub_socket, no spider_addr) trades: the run hosts the Hub in
// this process through the same serveHub `bot hub` runs, the derived declaration is registered with it, the
// strategy's order fills against the paper venue fed by the Hub's market stream, and the run shuts down in order.
func TestPlainDryRunTradeHostsTheHubInProcessAndFills(t *testing.T) {
	r := newInprocRun(t, "dry_run", "")
	env := r.env()
	if err := r.runUntilFilled(env); err != nil {
		t.Fatal(err)
	}
	if !env.Hub {
		t.Fatal("a plain config trades through a Hub")
	}
	if !strings.HasSuffix(env.hostedSocket, "h.sock") {
		t.Fatalf("the run was not pointed at the hosted Hub socket: %q", env.hostedSocket)
	}
	if _, ok := r.spec.View().Execution["hub_socket"]; ok {
		t.Fatal("hosting the Hub changed the loaded configuration")
	}
}

// RT7-001: two strategies with capital_weight and no `engine` start and trade, their weights declared to the Hub.
func TestPlainDryRunTradeWithWeightedStrategies(t *testing.T) {
	layout := inprocSingle
	layout.policies = "  - {name: %[1]s, run_timeframes: [1m], capital_weight: 0.5}\n  - {name: %[1]s, run_timeframes: [1m], capital_weight: 0.3}\n"
	r := newInprocRunOf(t, "dry_run", "", layout)
	if err := r.runUntilFilled(r.env()); err != nil {
		t.Fatal(err)
	}
}

func (e *inprocExchange) FetchOHLCV(string, string, int64, int, map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	return nil, nil
}

func (e *inprocExchange) Info() *banexg.ExgInfo {
	if e.venueID != "" {
		return &banexg.ExgInfo{ID: e.venueID, MarketType: banexg.MarketSpot}
	}
	if e.spot {
		return &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketSpot}
	}
	return &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketLinear}
}
func (e *inprocExchange) GetExg() *banexg.Exchange {
	exg := e.automaticMixedLiveExchange.GetExg()
	exg.ExgInfo = e.Info()
	if e.quote != "" {
		exg.CurrenciesByCode = map[string]*banexg.Currency{e.quote: {Code: e.quote, Precision: 8, PrecMode: banexg.PrecModeDecimalPlace}}
	}
	return exg
}
func (e *inprocExchange) CurrencyByCode(code string) *banexg.Currency {
	return e.GetExg().CurrencyByCode(code)
}
func (e *inprocExchange) IsContract(string) bool { return !e.spot }

// the one market the broker lists: a linear USD perpetual, or for a spot session the spot pair ASSET2/USD
func (e *inprocExchange) market() *banexg.Market {
	if e.symbol != "" {
		m, _ := (&mixedReplayExchange{}).GetMarket(e.symbol)
		m.ID, m.Base, m.Quote, m.Settle, m.Type = strings.ReplaceAll(e.symbol, "/", ""), strings.SplitN(e.symbol, "/", 2)[0], e.quote, "", banexg.MarketSpot
		m.Contract, m.Linear, m.Swap, m.Spot = false, false, false, true
		return m
	}
	if e.spot {
		m, _ := (&mixedReplayExchange{}).GetMarket("ASSET2/USD")
		m.ID, m.Base, m.Settle, m.Type = "ASSET2USD", "ASSET2", "", banexg.MarketSpot
		m.Contract, m.Linear, m.Swap, m.Spot = false, false, false, true
		return m
	}
	m, _ := (&mixedReplayExchange{}).GetMarket("ASSET1/USD:USD")
	m.ID = "ASSET1USD"
	return m
}

func (e *inprocExchange) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	m := e.market()
	if m.Symbol != symbol {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "no market %s", symbol)
	}
	return m, nil
}

func (e *inprocExchange) LoadMarkets(bool, map[string]any) (banexg.MarketMap, *errs.Error) {
	m := e.market()
	return banexg.MarketMap{m.Symbol: m}, nil
}
func (e *inprocExchange) GetCurMarkets() banexg.MarketMap {
	m := e.market()
	return banexg.MarketMap{m.Symbol: m}
}

// Single writer per account: while one run owns the account, a second `trade` of the same account identity (same data
// directory, so the same sender lease) is refused with the lease's typed error, whichever process hosts the Hub.
func TestSecondPlainTradeOnTheSameAccountIsRefusedByTheLease(t *testing.T) {
	r := newInprocRun(t, "dry_run", "")
	first := r.env()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runLive(ctx, first) }()
	for r.bars.Load() < 2 {
		select {
		case err := <-done:
			t.Fatalf("the first run ended early: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
	}
	second := r.env()
	secondCtx, secondCancel := context.WithTimeout(ctx, 30*time.Second)
	defer secondCancel()
	err := runLive(secondCtx, second)
	if err == nil {
		t.Fatal("a second run on the same account started")
	}
	if !errors.Is(err, store.ErrLeaseHeld) {
		t.Fatalf("the second run was refused, but not by the sender lease: %v", err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("the first run did not shut down")
	}
}

// the proof the production transport asks the SDK for (read-only checks, no network here)
func (e *inprocExchange) VerifyExecution(_ context.Context, account, currency string) (banexg.ExecutionProof, *errs.Error) {
	return banexg.ExecutionProof{Account: account, Currency: currency, EvidenceID: "inproc-fake-verified", ContextBound: true, StableClientID: true, QueryClientID: true,
		CompleteCumulativeReports: true, CompleteAccountSnapshot: true, SettledCash: true, NetLinearPositions: true}, nil
}

// A plain prod config with credentials trades through the same in-process Hub: the robot registers the account (the
// credentials travel in the registration only), the Hub's venue adapter (the production banexg adapter and
// transport over the fake broker) sends the order, and the fill comes back as the order's fill.
func TestPlainProdTradeHostsTheHubInProcessAndFills(t *testing.T) {
	r := newInprocRun(t, "prod", "")
	// credentials of the account (fixture values)
	r.spec = r.specWith(func(c *config.Config) {
		c.Accounts["default"].Venue = "binance"
		c.Accounts["default"].Prod = &config.ApiSecretConfig{APIKey: "fixture-key", APISecret: "fixture-secret"}
	})
	env := r.env()
	if err := r.runUntilFilled(env); err != nil {
		t.Fatal(err)
	}
	r.exchange.mu.Lock()
	position := r.exchange.positions["ASSET1/USD:USD"]
	r.exchange.mu.Unlock()
	if position == 0 {
		t.Fatal("the venue never received the order")
	}
}

func (r *inprocRun) specWith(change func(*config.Config)) *config.Spec {
	return r.spec.Derive(change)
}

// One in-process Hub serves two accounts of one venue, spot and linear (`accounts.<name>.market_type`), under one
// account-less policy: the policy runs on both, each account trades only the pairs of its market type, the
// ledgers are separate, and both entries fill against the paper venue of their own session.
func TestPlainTradeHostsOneHubForSpotAndLinearAccounts(t *testing.T) {
	r := newInprocRunOf(t, "dry_run", "", inprocLayout{
		markets:  "{spot: {venue: binance, type: spot, profile: crypto}, perp: {venue: binance, type: linear, profile: crypto}}",
		accounts: "{cash: {market_type: spot}, fut: {market_type: linear}}",
		pairs:    "['ASSET1/USD:USD', 'ASSET2/USD']",
		want:     2,
	})
	env := r.env()
	if err := r.runUntilFilled(env); err != nil {
		t.Fatal(err)
	}
	var traded []string
	r.jobs.Range(func(key, _ any) bool { traded = append(traded, key.(string)); return true })
	slices.Sort(traded)
	if strings.Join(traded, ",") != "cash ASSET2/USD,fut ASSET1/USD:USD" {
		t.Fatalf("(account, instrument) jobs = %v, want each account on the pairs of its market type only", traded)
	}
	// each session read only its own market's book
	r.spot.mu.Lock()
	spotBooks := maps.Clone(r.spot.books)
	r.spot.mu.Unlock()
	r.exchange.mu.Lock()
	linearBooks := maps.Clone(r.exchange.books)
	r.exchange.mu.Unlock()
	if spotBooks["ASSET2/USD"] == 0 || spotBooks["ASSET1/USD:USD"] != 0 || linearBooks["ASSET1/USD:USD"] == 0 || linearBooks["ASSET2/USD"] != 0 {
		t.Fatalf("books read: spot %v linear %v", spotBooks, linearBooks)
	}
	// two accounts, two ledgers under the data directory
	ledgers, err := filepath.Glob(filepath.Join(r.spec.DataDir(), "execution", "*", "ledger.db"))
	if err != nil || len(ledgers) != 2 {
		t.Fatalf("ledgers = %v (%v), want one per account", ledgers, err)
	}
}

// Two venues, two quote currencies, one account-less policy and one shared pair list: each account registers only
// the instruments of its own venue session, settles in its own currency on its own capital, and fills. The policy
// runs on both accounts, but account `usd` never sees the EUR pair and account `eur` never sees the USD one.
func TestPlainTradeKeepsEachAccountOnItsOwnVenueCurrencyAndCapital(t *testing.T) {
	r := newInprocRunOf(t, "dry_run", "", inprocLayout{
		markets:  "{usd: {venue: binance, type: linear, profile: crypto}, eur: {venue: bybit, type: spot, profile: crypto, quote: EUR}}",
		accounts: "{usd_acc: {venue: binance}, eur_acc: {venue: bybit}}",
		pairs:    "['ASSET1/USD:USD', 'ASSET3/EUR']",
		want:     2,
		wallet:   "{USD: 1000, EUR: 700}",
		fx:       "{EUR/USD: 1}",
	})
	r.byName = map[string]banexg.Venue{"binance": r.exchange, "bybit": newInprocQuoted("bybit", "ASSET3/EUR", "EUR")}
	decls, byAccount, err := resolveTimeSeriesAccounts(r.spec)
	if err != nil || len(byAccount) != 0 {
		t.Fatalf("static derivation: %v %+v", err, byAccount)
	}
	for account, want := range map[string]struct {
		ids, currency string
		capital       float64
	}{"usd_acc": {"ASSET1/USD:USD", "USD", 1000}, "eur_acc": {"ASSET3/EUR", "EUR", 700}} {
		d := decls[account]
		if got := strings.Join(declIDs(d), ","); got != want.ids || d.Settlement != want.currency || d.Capital != want.capital {
			t.Fatalf("%s declares %q %s %v, want %q %s %v", account, got, d.Settlement, d.Capital, want.ids, want.currency, want.capital)
		}
	}
	for _, account := range []string{"usd_acc", "eur_acc"} {
		if ledgerStoreExists(r.spec, account) {
			t.Fatalf("%s: no ledger exists before the first start", account)
		}
	}
	if err := r.runUntilFilled(r.env()); err != nil {
		t.Fatal(err)
	}
	// `tool check-account` finds the ledger the Hub created for each account by the derived path
	for _, account := range []string{"usd_acc", "eur_acc"} {
		if !ledgerStoreExists(r.spec, account) {
			t.Fatalf("%s: the derived ledger path %q is not where the Hub keeps the ledger", account, ledgerStorePath(r.spec, account))
		}
	}
	var traded []string
	r.jobs.Range(func(key, _ any) bool { traded = append(traded, key.(string)); return true })
	slices.Sort(traded)
	if strings.Join(traded, ",") != "eur_acc ASSET3/EUR,usd_acc ASSET1/USD:USD" {
		t.Fatalf("(account, instrument) jobs = %v, want each account on the pairs of its own venue only", traded)
	}
	ledgers, globErr := filepath.Glob(filepath.Join(r.spec.DataDir(), "execution", "*", "ledger.db"))
	if globErr != nil || len(ledgers) != 2 {
		t.Fatalf("ledgers = %v (%v), want one per account", ledgers, globErr)
	}
}

// SIGINT/SIGTERM cancel the run and then stop every process of the root, which ends the hosted Hub before the run
// closes it: that is the requested stop, not a Hub that stopped on its own.
func TestInProcessHubStoppedByShutdownIsNotAFailure(t *testing.T) {
	// the Hub may be blocked anywhere when the root stops it: repeat to meet both of its ways of ending
	for range 5 {
		shutdownInProcessHub(t)
	}
}

func shutdownInProcessHub(t *testing.T) {
	r := newInprocRun(t, "dry_run", "")
	env := r.env()
	var hosted *explicitEntrySession
	env.hubSeams.Session = func(parent context.Context, spec *config.Spec) (*explicitEntrySession, *config.Spec, *errs.Error) {
		session, snapshot, err := r.session(parent, spec)
		hosted = session
		return session, snapshot, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	exit := make(chan error, 1)
	hub, err := env.startInProcessHub(ctx, func(err error) { exit <- err })
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	hosted.root.StopAndWaitProcesses()
	select {
	case <-hub.done:
	case <-time.After(20 * time.Second):
		t.Fatal("the Hub did not stop with its process")
	}
	if err := hub.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-exit:
		t.Fatalf("a requested shutdown was reported as a Hub failure: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
}
