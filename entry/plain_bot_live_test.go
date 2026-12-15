package entry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ords "github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/config"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/factor/runner"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg"
)

// A plain bot configuration (strategy, market, pairs, wallet_amounts, account: no execution declaration) starts a
// time-series account owner through the production engine path and trades: the engine derives the declaration
// (instruments from the pairs, risk caps from the capital, ledger paths under the data directory), the account
// owner binds the venue units, and the strategy's order is placed and filled through the in-process Hub port.
// Only the venue SDK, the market data source and the account verification are fixtures.
func TestPlainBotConfigStartsAndFillsThroughEmbeddedHub(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	socketJoined := make(chan struct{})
	go func() {
		defer close(socketJoined)
		if conn, err := listener.Accept(); err == nil {
			defer conn.Close()
			_, _ = io.Copy(io.Discard, conn)
		}
	}()
	suffix := time.Now().UnixNano()
	provider := fmt.Sprintf("plain_bot_provider_%d", suffix)
	source := fmt.Sprintf("plain_bot_source_%d", suffix)
	strategy := "plain-bot-ts"
	body := "env: prod\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USD\npairs: ['ASSET1/USD:USD']\nwallet_amounts: {USD: 1000}\naccounts: {default: {}}\nspider_addr: '" + listener.Addr().String() + "'\n" +
		"execution: {live_provider: " + provider + "}\nrun_policy:\n  - name: " + strategy + "\n    run_timeframes: [1m]\n"
	spec, loadErr := config.LoadSpec(liveLoad(&config.LoadOptions{NoDefault: true, DataDir: dir, ConfigData: body}), false)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	if res := InspectLiveRunSpec(spec, InspectOptions{SkipStrategyNames: true}); len(res.Execution) != 1 || res.Execution[0].MaxVirtualGross != "1000" {
		t.Fatalf("static inspection disagrees with the declaration: %+v %+v", res.Execution, res.Problems)
	}
	snapshot, snapErr := spec.ForRuntime()
	if snapErr != nil {
		t.Fatal(snapErr)
	}
	exchange := &automaticMixedLiveExchange{legacyEntryExchange: legacyEntryExchange{liveEntryExchange: liveEntryExchange{trades: make(chan *banexg.MyTrade)}, positions: map[string]float64{}, orders: map[string]*banexg.Order{}, prices: map[string]float64{"ASSET1/USD:USD": 100}, books: map[string]int{}, cash: 1000}}
	symbol := &orm.Instrument{ID: 1, Symbol: "ASSET1/USD:USD", Scope: "mixedfixture", Kind: orm.KindPerp}
	var declared chan [3]string = make(chan [3]string, 1)
	if err := RegisterFactorLiveBinding(provider, func(_ context.Context, _ banexg.Venue, _ *config.Spec, c runner.Config) (FactorLiveBinding, error) {
		e := c.Execution
		declared <- [3]string{e.MaxVirtualGross.String(), e.StorePath, e.MarginRate.String()}
		key := ledger.AccountKey{VenueSessionIdentity: dir, Account: c.AccountID, SettlementDomain: c.Manifest.Currency}
		return FactorLiveBinding{Account: key, Transport: &liveEntryTransport{key: key}, BootstrapCapital: true, Symbols: map[int32]*orm.Instrument{1: symbol},
			VerifyFunding: func(context.Context, string) (string, error) { return "plain-bot-fixture", nil },
			Record: func(series *orm.DataSeries, received int64) (fstore.VersionRecord, error) {
				return fstore.VersionRecord{Series: *series, EventTime: series.EndMS, AvailableAt: series.EndMS, IngestedAt: received, Revision: 1, SourceVersion: "v1"}, nil
			}}, nil
	}); err != nil {
		t.Fatal(err)
	}
	var callbacks atomic.Int32
	strat.RegisterStrategy(strategy, func(*config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{
			Spec: strat.Spec{RunTimeFrames: []string{"1m"}, WarmupNum: 1},
			Handlers: strat.Handlers{
				OnDataSubs: func(job *strat.StratJob) []*series.DataSub {
					return []*series.DataSub{{Source: source, TimeFrame: "event", Ins: job.Ins, Fields: []string{"close"}}}
				},
				OnData: func(job *strat.StratJob, event *strat.DataEvent) {
					if event.IsWarmUp || callbacks.Add(1) != 1 {
						return
					}
					if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "plain-bot", Amount: 1}); err != nil {
						t.Error(err)
					}
					if _, _, err := ords.ProcessJobOrders(job); err != nil {
						t.Error(err)
					}
				},
			},
		}
	})
	t.Cleanup(func() { engine.UnregisterStrategy(strategy) })
	sourceCtx, stop := context.WithCancel(ctx)
	defer stop()
	sourceJoined := make(chan struct{})
	if err := datasource.RegisterDataSourceFactory(source, func() datasource.DataSource {
		return &legacyEntrySource{liveEntrySource: liveEntrySource{name: source}, run: func(runCtx context.Context, subs []*series.DataSub, sink datasource.DataSink) error {
			defer close(sourceJoined)
			if len(subs) != 1 || subs[0].Ins.ID != 1 {
				return fmt.Errorf("the derived instrument was not subscribed: %+v", subs)
			}
			grid := (time.Now().UnixMilli()/100 - 2) * 100
			emit := func(at int64, closed bool) error {
				return sink.Emit(subs[0], []*orm.DataRecord{{Sid: 1, TimeMS: at, EndMS: at, Closed: closed, Values: map[string]any{"close": 100.0}}})
			}
			if err := emit(grid, true); err != nil {
				return err
			}
			if err := emit(time.Now().UnixMilli()-1, false); err != nil {
				return err
			}
			deadline := time.NewTimer(10 * time.Second)
			defer deadline.Stop()
			for {
				exchange.mu.Lock()
				filled := exchange.positions["ASSET1/USD:USD"] != 0
				exchange.mu.Unlock()
				if filled && callbacks.Load() >= 1 {
					stop()
					<-runCtx.Done()
					return runCtx.Err()
				}
				select {
				case <-time.After(5 * time.Millisecond):
				case <-deadline.C:
					exchange.mu.Lock()
					detail := fmt.Sprintf("orders=%d books=%v", len(exchange.orders), exchange.books)
					exchange.mu.Unlock()
					return fmt.Errorf("the plain bot did not fill: callbacks=%d%s", callbacks.Load(), detail)
				case <-runCtx.Done():
					return runCtx.Err()
				}
			}
		}}
	}); err != nil {
		t.Fatal(err)
	}

	storage, _ := factorKlineStorageFixture(t, time.Now().UnixMilli()/60000*60000)
	session := &explicitEntrySession{process: runtimepkg.NewProcess(), runSpec: spec, ctx: ctx, cancel: cancel, live: fakeSoleVenue(exchange), hooks: LaunchHooks{Verify: skipAccountVerify}, storage: storage, netDisable: true}
	t.Cleanup(session.close)
	live := timeSeriesEngine{}
	plan, planErr := live.Plan(spec, CommandTrade)
	if planErr != nil {
		t.Fatal(planErr)
	}
	env := &LiveEnv{Spec: spec, Plan: plan, engine: live, Session: session, Snapshot: snapshot}
	if err := live.PrepareLive(env); err != nil {
		t.Fatal(err)
	}
	if env.Hub {
		t.Fatal("a registered provider must select the embedded account owner")
	}
	if err := live.BindLive(ctx, env, "default"); err != nil {
		t.Fatal(err)
	}
	got := <-declared
	if got[0] != "1000" || got[2] != "1" || !strings.HasSuffix(got[1], "execution/ledgers/prod/default/ledger.db") {
		t.Fatalf("effective declaration reached the account owner as %v", got)
	}
	runErr := live.Live(sourceCtx, env, "default")
	if runErr != nil && !errors.Is(runErr, context.Canceled) {
		t.Fatal(runErr)
	}
	exchange.mu.Lock()
	position := exchange.positions["ASSET1/USD:USD"]
	exchange.mu.Unlock()
	if position == 0 || callbacks.Load() < 1 {
		t.Fatalf("no order was placed and filled: position=%v callbacks=%d", position, callbacks.Load())
	}
	for _, joined := range []<-chan struct{}{sourceJoined, socketJoined} {
		select {
		case <-joined:
		case <-time.After(2 * time.Second):
			t.Fatal("live resource did not join")
		}
	}
}

// liveLoad applies what `trade` loads with (no time range is required).
func liveLoad(opts *config.LoadOptions) *config.LoadOptions {
	live := LiveLoadOptions(*opts)
	return &live
}

// A plain dry_run bot (the default topology: a Hub owns the paper account) registers its derived declaration with
// the Hub, which applies its own strict rules to it (units, capital, risk caps), and trades through the Hub.
func TestPlainDryRunBotRegistersDerivedDeclarationWithHubAndBooksOrder(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		if conn, err := listener.Accept(); err == nil {
			defer conn.Close()
			_, _ = io.Copy(io.Discard, conn)
		}
	}()
	socketDir, err := os.MkdirTemp("", "ban-plain-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(socketDir)
	socket := filepath.Join(socketDir, "s")
	suffix := time.Now().UnixNano()
	source := fmt.Sprintf("plain_hub_source_%d", suffix)
	strategy := "plain-hub-ts"
	body := "env: dry_run\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USD\npairs: ['ASSET1/USD:USD']\nwallet_amounts: {USD: 1000}\nleverage: 3\naccounts: {default: {}}\nspider_addr: '" + listener.Addr().String() + "'\n" +
		"execution: {hub_socket: '" + socket + "'}\nrun_policy:\n  - name: " + strategy + "\n    run_timeframes: [1m]\n"
	spec, loadErr := config.LoadSpec(liveLoad(&config.LoadOptions{NoDefault: true, DataDir: dir, ConfigData: body}), false)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	snapshot, snapErr := spec.ForRuntime()
	if snapErr != nil {
		t.Fatal(snapErr)
	}
	exchange := &automaticMixedLiveExchange{legacyEntryExchange: legacyEntryExchange{liveEntryExchange: liveEntryExchange{trades: make(chan *banexg.MyTrade)}, positions: map[string]float64{}, orders: map[string]*banexg.Order{}, prices: map[string]float64{"ASSET1/USD:USD": 100}, books: map[string]int{}, cash: 1000}}
	symbol := &orm.Instrument{ID: 1, Symbol: "ASSET1/USD:USD", Scope: "mixedfixture", Kind: orm.KindPerp}

	// the Hub: the registration goes through the Hub's own strict decoder, then a paper account serves it
	var registered atomic.Pointer[HubAccountConfig]
	// The Hub: the production plan step (strict decoder and host manifest) and the production additional
	// registration (strategy contributors), over a paper account without the venue market stream.
	hubRoot := filepath.Join(dir, "hubroot")
	hubInstance, err := hub.NewHub(func(hubCtx context.Context, request hub.HubAccountRegistration) (hub.HubAccountBinding, error) {
		c, err := planHubAccount(hubCtx, hubRoot, "", true, request)
		if err != nil {
			return hub.HubAccountBinding{}, err
		}
		registered.Store(&c)
		registry := &account.AccountRegistry{}
		owner, err := registry.Acquire(request.Account)
		if err != nil {
			return hub.HubAccountBinding{}, err
		}
		paper, err := venue.NewPaperAdapter(c.PaperCash, c.PaperFee, c.PaperSlippage)
		if err != nil {
			return hub.HubAccountBinding{}, err
		}
		service, err := account.NewSharedAccount(owner, account.SharedExecutionOptions{Memory: true, Adapter: paper, AuthoritativeSnapshot: true})
		if err != nil {
			return hub.HubAccountBinding{}, err
		}
		borrow := service.Borrow()
		defer borrow.Release()
		if err := borrow.RegisterRiskPolicy("hub-v1", c.Risk); err != nil {
			return hub.HubAccountBinding{}, err
		}
		if err := borrow.BootstrapCapital(hubCtx, c.Capital, time.Now().UnixMilli()); err != nil {
			return hub.HubAccountBinding{}, err
		}
		units := make([]ledger.Instrument, 0, len(c.Instruments))
		for _, unit := range c.Instruments {
			units = append(units, unit.Instrument)
		}
		if err := borrow.RegisterAccountQuotes(units, func(_ context.Context, _ string, now int64) (ledger.VisibleQuote, error) {
			return ledger.VisibleQuote{Bid: dnum.NewFromInt(100), Ask: dnum.NewFromInt(100), AtMS: now, ReceivedMS: now, ValidUntilMS: now + 60000}, nil
		}, func() int64 { return time.Now().UnixMilli() }); err != nil {
			return hub.HubAccountBinding{}, err
		}
		if err := borrow.Reconcile("ready", time.Now().UnixMilli()); err != nil {
			return hub.HubAccountBinding{}, err
		}
		additional := hubAdditionalRegistration(service, c)
		if err := additional(hubCtx, request); err != nil {
			return hub.HubAccountBinding{}, err
		}
		return hub.HubAccountBinding{Account: service, Shutdown: func() error { err := service.Close(); registry.Close(); return err }, RegisterAdditional: additional}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hubInstance.Close()
	server, err := hub.ListenHubUnix(socket, hubInstance)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	hubFailures := make(chan string, 8)
	server.SetErrorObserver(func(path string, err error) {
		select {
		case hubFailures <- path + ": " + err.Error():
		default:
		}
	})

	var callbacks atomic.Int32
	var booked atomic.Bool
	strat.RegisterStrategy(strategy, func(*config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{
			Spec: strat.Spec{RunTimeFrames: []string{"1m"}, WarmupNum: 1},
			Handlers: strat.Handlers{
				OnDataSubs: func(job *strat.StratJob) []*series.DataSub {
					return []*series.DataSub{{Source: source, TimeFrame: "event", Ins: job.Ins, Fields: []string{"close"}}}
				},
				OnData: func(job *strat.StratJob, event *strat.DataEvent) {
					if event.IsWarmUp || callbacks.Add(1) != 1 {
						return
					}
					if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "plain-hub", Amount: 1}); err != nil {
						t.Error(err)
					}
					entered, _, err := ords.ProcessJobOrders(job)
					if err != nil {
						t.Error(err)
					}
					// the Hub booked the strategy's order (a shared lot of its ledger) under the derived limits
					if len(entered) == 1 && entered[0].Info["shared_lot"] != nil {
						booked.Store(true)
					}
				},
			},
		}
	})
	t.Cleanup(func() { engine.UnregisterStrategy(strategy) })
	filled := make(chan struct{})
	var sources []datasource.DataSource
	sources = append(sources, &legacyEntrySource{liveEntrySource: liveEntrySource{name: source}, run: func(runCtx context.Context, subs []*series.DataSub, sink datasource.DataSink) error {
		if len(subs) != 1 {
			return fmt.Errorf("unexpected subscriptions: %+v", subs)
		}
		grid := (time.Now().UnixMilli()/100 - 2) * 100
		for _, closed := range []bool{true, false} {
			at := grid
			if !closed {
				at = time.Now().UnixMilli() - 1
			}
			if err := sink.Emit(subs[0], []*orm.DataRecord{{Sid: subs[0].Ins.ID, TimeMS: at, EndMS: at, Closed: closed, Values: map[string]any{"close": 100.0}}}); err != nil {
				return err
			}
		}
		select {
		case <-filled:
		case <-runCtx.Done():
		case <-time.After(10 * time.Second):
			detail := ""
			return fmt.Errorf("the dry_run bot did not book an order at the Hub: callbacks=%d%s", callbacks.Load(), detail)
		}
		return runCtx.Err()
	}})

	storage, _ := factorKlineStorageFixture(t, time.Now().UnixMilli()/60000*60000)
	session := &explicitEntrySession{process: runtimepkg.NewProcess(), runSpec: spec, ctx: ctx, cancel: cancel, live: fakeSoleVenue(exchange), hooks: LaunchHooks{Verify: skipAccountVerify}, storage: storage, netDisable: true}
	t.Cleanup(session.close)
	live := timeSeriesEngine{}
	plan, planErr := live.Plan(spec, CommandTrade)
	if planErr != nil {
		t.Fatal(planErr)
	}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	var orderSeen atomic.Bool
	env := &LiveEnv{Spec: spec, Plan: plan, engine: live, Session: session, Snapshot: snapshot, Startup: func(startCtx context.Context, shell *runtimepkg.LiveShell) error {
		go func() {
			for startCtx.Err() == nil {
				if booked.Load() {
					orderSeen.Store(true)
					close(filled)
					stop()
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		}()
		return nil
	}}
	if err := live.PrepareLive(env); err != nil {
		t.Fatal(err)
	}
	if !env.Hub {
		t.Fatal("a plain dry_run bot must trade through the Hub")
	}
	public, err := robotPublicSnapshot(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	env.Public = public
	if err := live.BindLive(ctx, env, "default"); err != nil {
		select {
		case failure := <-hubFailures:
			t.Fatalf("the Hub refused the derived declaration: %v (%s)", err, failure)
		case <-time.After(time.Second):
			t.Fatalf("the Hub refused the derived declaration: %v", err)
		}
	}
	st := liveState[*tsLiveState](env, config.EngineTimeSeries)
	binding := st.bindings["default"]
	binding.Sources = sources
	binding.Symbols = map[int32]*orm.Instrument{1: symbol}
	st.bindings["default"] = binding
	got := registered.Load()
	if got == nil || got.Risk.MaxVirtualGross.String() != "3000" || got.Risk.MaxAccountMargin.String() != "1000" || got.Risk.MarginRate.String() != "0.33333334" || got.PaperCash.String() != "1000" || len(got.Instruments) != 1 || got.PaperFunding != config.FundingVenueRate {
		t.Fatalf("the Hub registration is not the derived declaration: %+v", got)
	}
	runErr := live.Live(runCtx, env, "default")
	if runErr != nil && !errors.Is(runErr, context.Canceled) {
		t.Fatal(runErr)
	}
	if !orderSeen.Load() {
		t.Fatal("no order was booked by the Hub")
	}
}
