package entry

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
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
type inprocExchange struct{ *automaticMixedLiveExchange }

func newInprocExchange() *inprocExchange {
	return &inprocExchange{&automaticMixedLiveExchange{legacyEntryExchange: legacyEntryExchange{liveEntryExchange: liveEntryExchange{trades: make(chan *banexg.MyTrade)}, positions: map[string]float64{}, orders: map[string]*banexg.Order{}, prices: map[string]float64{"ASSET1/USD:USD": 100}, books: map[string]int{}, cash: 1000}}}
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
	exchange *inprocExchange
	strategy string
	filled   atomic.Bool
	bars     atomic.Int32
}

func newInprocRun(t *testing.T, env, extra string) *inprocRun {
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
	r := &inprocRun{t: t, exchange: newInprocExchange(), strategy: fmt.Sprintf("inproc-ts-%d", suffix)}
	source := fmt.Sprintf("inproc_source_%d", suffix)
	body := "env: " + env + "\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USD\npairs: ['ASSET1/USD:USD']\nwallet_amounts: {USD: 1000}\naccounts: {default: {}}\ndatabase:\n  url: " + strconv.Quote(backend.URL) + "\n  db_type: timescale\n  auto_create: true\n  migrate: true\n" + extra +
		"run_policy:\n  - name: " + r.strategy + "\n    run_timeframes: [1m]\n"
	spec, err := config.LoadSpec(liveLoad(&config.LoadOptions{NoDefault: true, DataDir: dataDir, ConfigData: body}), false)
	if err != nil {
		t.Fatal(err)
	}
	r.spec = spec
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
					if r.bars.Add(1) == 1 {
						if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "inproc", Amount: 1}); err != nil {
							t.Error(err)
						}
					} else {
						for _, od := range job.Orders().List(strat.Long) {
							if od.Enter != nil && od.Enter.Filled >= 1 && od.Enter.Status >= ormo.OdStatusClosed {
								r.filled.Store(true)
							}
						}
					}
					if _, _, err := ords.ProcessJobOrders(job); err != nil {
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
			if len(subs) != 1 {
				return fmt.Errorf("unexpected subscriptions: %+v", subs)
			}
			at := (time.Now().UnixMilli()/100 - 2) * 100
			for i := 0; ; i++ {
				if err := sink.Emit(subs[0], []*orm.DataRecord{{Sid: subs[0].Ins.ID, TimeMS: at, EndMS: at, Closed: true, Values: map[string]any{"close": 100.0}}}); err != nil {
					return err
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
	session.newVenue = func(string, map[string]interface{}) (banexg.Venue, *errs.Error) { return r.exchange, nil }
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
		Venue:   func(string, map[string]interface{}) (banexg.Venue, *errs.Error) { return r.exchange, nil },
	}}
}

// waitFilled runs the plain trade until the strategy sees its entry filled, then stops it and returns its result.
func (r *inprocRun) runUntilFilled(env *LiveEnv) error {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runLive(ctx, env) }()
	deadline := time.After(30 * time.Second)
	for !r.filled.Load() {
		select {
		case err := <-done:
			return fmt.Errorf("the run ended before the order filled: %w", err)
		case <-deadline:
			cancel()
			<-done
			return fmt.Errorf("no fill: bars=%d", r.bars.Load())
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
	case <-time.After(20 * time.Second):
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

func (e *inprocExchange) FetchOHLCV(string, string, int64, int, map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	return nil, nil
}

func (*inprocExchange) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketLinear}
}
func (e *inprocExchange) GetExg() *banexg.Exchange {
	exg := e.automaticMixedLiveExchange.GetExg()
	exg.ExgInfo = e.Info()
	return exg
}

// the one market the broker lists: a linear USD perpetual
func inprocMarket() *banexg.Market {
	m, _ := (&mixedReplayExchange{}).GetMarket("ASSET1/USD:USD")
	m.ID = "ASSET1USD"
	return m
}

func (e *inprocExchange) LoadMarkets(bool, map[string]any) (banexg.MarketMap, *errs.Error) {
	return banexg.MarketMap{"ASSET1/USD:USD": inprocMarket()}, nil
}
func (e *inprocExchange) GetCurMarkets() banexg.MarketMap {
	return banexg.MarketMap{"ASSET1/USD:USD": inprocMarket()}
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
