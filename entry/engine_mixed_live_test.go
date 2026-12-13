package entry

import (
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/strat/engine"

	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ords "github.com/banbox/banbot/biz/orders"
	trd "github.com/banbox/banbot/biz/trader"
	"github.com/banbox/banbot/series"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	faccount "github.com/banbox/banbot/factor/account"
	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banbot/factor/runner"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func TestMixedLiveAccountConfigScopesPoliciesAndAccounts(t *testing.T) {
	cfg := &config.Config{Accounts: map[string]*config.AccountConfig{"a": {}, "b": {}}, Policies: []*config.RunPolicyConfig{{Name: "a"}, {Name: "b"}}}
	got := mixedLiveAccountConfig(cfg, "a", []*config.RunPolicyConfig{{Name: "a"}})
	if len(got.Accounts) != 1 || got.Accounts["a"] == nil || len(got.Policies) != 1 {
		t.Fatal("unscoped runtime")
	}
	if len(cfg.Accounts) != 2 || len(cfg.Policies) != 2 {
		t.Fatal("mutated source")
	}
}

func TestMixedLiveBuildsRealJobsOnSharedAccount(t *testing.T) {
	dir := t.TempDir()
	body := "config_version: 2\nenv: prod\ntime_start: '20240101'\ntime_end: '20240102'\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USD\npairs: ['ASSET/USD:USD']\naccounts: {default: {}}\nrun_policy:\n  - name: mixed-live-ts\n    capital_weight: 0.5\n    run_timeframes: [1m]\n"
	spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: dir, ConfigData: body}, false)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := spec.ForRuntime()
	if err != nil {
		t.Fatal(err)
	}
	callbacks := 0
	strat.RegisterStrategy("mixed-live-ts", func(*config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnBar: func(job *strat.StratJob) {
					callbacks++
					if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "mixed-live", Amount: 1}); err != nil {
						t.Error(err)
					}
				},
			},
		}
	})
	t.Cleanup(func() { strat.UnregisterStrategy("mixed-live-ts") })
	ex := &mixedReplayExchange{}
	unit, unitErr := mixedReplayInstrument(ex, "ASSET/USD:USD", "USD")
	if unitErr != nil {
		t.Fatal(unitErr)
	}
	c := runner.Config{
		AccountConfig: runner.AccountConfig{
			AccountID:         "default",
			AccountInitialNAV: 1000,
			InitialNAV:        500,
			Execution:         faccount.ExecutionConfig{Instruments: map[int32]ledger.Instrument{1: unit}, MarginRate: dnum.RequireFromString("0.1"), MaxAccountMargin: dnum.NewFromInt(1000), MaxVirtualGross: dnum.NewFromInt(2000), StrategyGrossLimit: dnum.NewFromInt(1000)},
		},
		DecisionConfig: runner.DecisionConfig{
			ExpiryMS: 60000,
		},
		OutputConfig: runner.OutputConfig{
			Manifest: research.ManifestSpec{Currency: "USD"},
		},
	}
	symbol := &orm.Instrument{ID: 1, Symbol: unit.ID, Scope: "mixedfixture", Kind: orm.KindPerp}
	binding := FactorLiveBinding{Symbols: map[int32]*orm.Instrument{1: symbol}}
	session := &explicitEntrySession{runSpec: spec, live: fakeSoleVenue(ex), hooks: LaunchHooks{Verify: skipAccountVerify}}
	capital, prepareErr := session.prepareMixedLiveBinding(snapshot, c, &binding)
	if prepareErr != nil {
		t.Fatal(prepareErr)
	}
	if !capital["mixed-live-ts"].Equal(dnum.NewFromInt(500)) || binding.Legacy == nil {
		t.Fatal("TS allocation missing", capital)
	}
	custom := binding
	custom.Legacy = &FactorLegacyLiveBinding{Bridge: binding.Legacy.Bridge}
	if _, err := session.prepareMixedLiveBinding(snapshot, c, &custom); err == nil {
		t.Fatal("custom live binding silently omitted configured TS jobs")
	}
	binding.Legacy.Bridge.Quote = func(_ string, now int64) (ledger.VisibleQuote, error) {
		return ledger.VisibleQuote{Bid: dnum.NewFromInt(100), Ask: dnum.NewFromInt(100), AtMS: now, ReceivedMS: now, ValidUntilMS: now + 60000}, nil
	}
	p := runtimepkg.NewProcess()
	t.Cleanup(p.Close)
	adapter, adapterErr := faccount.NewPaperAdapter(dnum.NewFromInt(1000), dnum.Zero, dnum.Zero)
	if adapterErr != nil {
		t.Fatal(adapterErr)
	}
	key := ledger.AccountKey{VenueSessionIdentity: dir, Account: "default", SettlementDomain: "USD"}
	// Live composition of a mixed account: the TS part trades through
	// ords.TSOrderMgr over an in-process Hub port onto the borrowed account.
	options := exacct.SharedExecutionOptions{StorePath: filepath.Join(dir, "execution.db"), SenderLeaseDir: filepath.Join(dir, "leases"), Adapter: adapter, AuthoritativeSnapshot: true}
	borrow, borrowErr := p.BorrowAccount(key, options)
	if borrowErr != nil {
		t.Fatal(borrowErr)
	}
	t.Cleanup(borrow.Release)
	embedded, embeddedErr := hub.NewEmbeddedHub(context.Background(), borrow.Service(), time.Second)
	if embeddedErr != nil {
		t.Fatal(embeddedErr)
	}
	t.Cleanup(func() {
		if err := embedded.Close(); err != nil {
			t.Error(err)
		}
	})
	hubBridge, hubErr := tsHubLocalBridge(snapshot, key, *binding.Legacy.Bridge, embedded.Port())
	if hubErr != nil {
		t.Fatal(hubErr)
	}
	rt, rtErr := p.NewRuntime(runtimepkg.Options{Context: context.Background(), Config: snapshot.View(), Mode: core.RunModeLive, Env: core.RunEnvProd, Markets: fakeAccountMarkets(ex, banexg.MarketLinear, key.Account), NetDisable: true, AccountOwnerKey: &key, SharedExecution: &options, HubOrderBridge: hubBridge, SharedMarketData: true})
	if rtErr != nil {
		t.Fatal(rtErr)
	}
	t.Cleanup(func() { rt.Close(); rt.Join() })
	for _, event := range []ledger.CashEvent{
		{ID: "deposit", Kind: ledger.ExternalCashChange, AccountDelta: dnum.NewFromInt(1000), Postings: []ledger.CashPosting{{Amount: dnum.NewFromInt(1000)}}, AtMS: 1},
		{ID: "allocate", Kind: ledger.CapitalTransfer, Postings: []ledger.CashPosting{{Amount: dnum.NewFromInt(-1000)}, {Strategy: "mixed-live-ts", Amount: dnum.NewFromInt(500)}, {Strategy: "cs", Amount: dnum.NewFromInt(500)}}, AtMS: 1},
	} {
		if err := rt.SharedExecution().CashEvent(event); err != nil {
			t.Fatal(err)
		}
	}
	if err := rt.SharedExecution().Reconcile("test-bootstrap", 1); err != nil {
		t.Fatal(err)
	}
	if cacheErr := rt.Symbols.CacheChecked(symbol); cacheErr != nil {
		t.Fatal(cacheErr)
	}
	if loadErr := loadMixedLiveJobs(rt, &binding); loadErr != nil {
		t.Fatal(loadErr)
	}
	if len(binding.Legacy.Jobs) != 1 || len(rt.FactorLegacySubscriptions()) == 0 {
		t.Fatal("real TS jobs not bound")
	}
	manager, ok := biz.GetOdMgr(rt.Trading, "default").(*ords.TSOrderMgr)
	if !ok {
		t.Fatalf("a mixed live account must build TSOrderMgr for its TS part, got %T", biz.GetOdMgr(rt.Trading, "default"))
	}
	t.Cleanup(func() { manager.CleanUp() })
	trader, traderErr := trd.NewTrader(rt.BizDeps())
	if traderErr != nil {
		t.Fatal(traderErr)
	}
	// The Hub order manager and the account run on the wall clock.
	barEnd := time.Now().UnixMilli() / 60000 * 60000
	rt.Clock.SetTimeMS(time.Now().UnixMilli())
	if feedErr := trader.FeedDataSeries(&orm.DataSeries{Sid: 1, Source: orm.SeriesSourceKline, TimeFrame: "1m", TimeMS: barEnd - 60000, EndMS: barEnd, Closed: true, Values: map[string]any{"open": 100.0, "high": 100.0, "low": 100.0, "close": 100.0, "volume": 1.0, "integer": int64(9), "nullable": nil}}); feedErr != nil {
		t.Fatal(feedErr)
	}
	if callbacks != 1 {
		t.Fatalf("TS callback did not execute: %d", callbacks)
	}
	// The paper venue reports the fill on its private report stream and the account's report worker applies it
	// asynchronously, so the fill reaches the projection some time after the command was accepted: poll the
	// projection until the fill is folded in instead of assuming it already is (under CPU load it is not).
	deadline := time.Now().Add(10 * time.Second)
	var last string
	for polls := 0; ; polls++ {
		if updateErr := manager.UpdateByDataSeries(nil, nil); updateErr != nil {
			t.Fatal(updateErr)
		}
		orders, lock := rt.Orders.GetOpenODs("default")
		lock.Lock()
		ok := len(orders) == 1
		last = fmt.Sprintf("%d orders", len(orders))
		for _, order := range orders {
			last = fmt.Sprintf("strategy=%q filled=%v", order.Strategy, order.Enter.Filled)
			ok = ok && order.Strategy == "mixed-live-ts" && order.Enter.Filled == 1
		}
		lock.Unlock()
		if ok {
			if polls > 0 {
				t.Logf("fill folded into the projection after %d extra polls (asynchronous report delivery)", polls)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("TS order missing from shared account or not filled/attributed within 10s after %d polls: %s", polls, last)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestMixedLiveUnknownTSFailsBeforeSessionIO(t *testing.T) {
	dir, path := factorYAMLFixture(t)
	factorSpec, err := config.LoadSpec(&config.LoadOptions{Configs: []string{path}, NoDefault: true}, false)
	if err != nil {
		t.Fatal(err)
	}
	configs, buildErr := buildFactorConfigs(factorSpec, runner.Events)
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	c := configs[0]
	c.Mode = runner.Trade
	c.Chunks = nil
	c.Execution = faccount.ExecutionConfig{StorePath: filepath.Join(dir, "ledger.db"), SenderLeaseDir: filepath.Join(dir, "leases"), Instruments: map[int32]ledger.Instrument{}, MarginRate: dnum.RequireFromString("0.1"), MaxAccountMargin: dnum.NewFromInt(10000), MaxVirtualGross: dnum.NewFromInt(20000), StrategyGrossLimit: dnum.NewFromInt(10000)}
	for sid, symbol := range c.Snapshot.SIDMap {
		c.Execution.Instruments[sid] = ledger.Instrument{ID: symbol, Version: "v1", Valuation: "linear_perpetual", SettlementCurrency: "USD", QuantityStep: dnum.RequireFromString("0.01"), PriceTick: dnum.RequireFromString("0.01"), ContractSize: dnum.NewFromInt(1), MoneyScale: 8}
	}
	body := "config_version: 2\ntime_start: '20240101'\ntime_end: '20240102'\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USD\naccounts: {default: {}}\nrun_policy:\n  - name: definitely-unregistered-mixed-live-ts\n    run_timeframes: [1m]\n"
	spec, loadErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: dir, ConfigData: body}, false)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	runErr := runLiveEngine(context.Background(), RunOptions{}, spec, factorEngine{}, nil, liveOptions{Configs: []runner.Config{c}, Provider: "", Out: io.Discard})
	if runErr == nil || !strings.Contains(runErr.Error(), "TS strategy definitely-unregistered-mixed-live-ts is not registered") {
		t.Fatalf("expected resource-free TS validation, got %v", runErr)
	}
	if _, statErr := os.Stat(c.Execution.StorePath); !os.IsNotExist(statErr) {
		t.Fatalf("ledger created before TS validation: %v", statErr)
	}
}

type automaticMixedLiveExchange struct{ legacyEntryExchange }

func (*automaticMixedLiveExchange) Info() *banexg.ExgInfo { return (&mixedReplayExchange{}).Info() }
func (*automaticMixedLiveExchange) GetExg() *banexg.Exchange {
	return (&mixedReplayExchange{}).GetExg()
}
func (*automaticMixedLiveExchange) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	return (&mixedReplayExchange{}).GetMarket(symbol)
}
func (*automaticMixedLiveExchange) CheckSymbols(symbols ...string) ([]string, []string) {
	return symbols, nil
}
func (*automaticMixedLiveExchange) GetLeverage(string, float64, string) (float64, float64) {
	return 1, 1
}

// lockedBuffer is the factor engine's output sink, read by the test while the engine still writes.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Len()
}

func TestMixedLiveAutomaticBindingRunsBothEnginesOutsideFactorUniverse(t *testing.T) {
	testMixedLiveAutomaticBinding(t, false)
}

func TestMixedLiveAutomaticBindingUsesFactoryTimeframes(t *testing.T) {
	testMixedLiveAutomaticBinding(t, true)
}

func testMixedLiveAutomaticBinding(t *testing.T, factoryFrames bool) {
	t.Helper()
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	socketJoined := make(chan struct{})
	go func() {
		defer close(socketJoined)
		conn, err := listener.Accept()
		if err == nil {
			defer conn.Close()
			_, _ = io.Copy(io.Discard, conn)
		}
	}()
	name := fmt.Sprintf("automatic_live_%d", time.Now().UnixNano())
	body := "config_version: 2\nenv: prod\ntime_start: '20240101'\ntime_end: '20240102'\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USD\npairs: ['ASSET1/USD:USD']\naccounts: {default: {}}\nspider_addr: '" + listener.Addr().String() + "'\nrun_policy:\n  - name: automatic-live-ts\n    capital_weight: 0.5\n    run_timeframes: [1m]\n"
	if factoryFrames {
		body = strings.Replace(body, "    run_timeframes: [1m]\n", "", 1)
	}
	spec, loadErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: dir, ConfigData: body}, false)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	snapshot, loadErr := spec.ForRuntime()
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	raw, err := os.ReadFile("../factor/runner/example.json")
	if err != nil {
		t.Fatal(err)
	}
	var c runner.Config
	if err = json.Unmarshal(raw, &c); err != nil {
		t.Fatal(err)
	}
	c.Mode = runner.Trade
	c.Chunks = nil
	c.AccountID = "default"
	c.StrategyID = "cs"
	c.InitialNAV = 500
	c.AccountInitialNAV = 1000
	c.DecisionInterval = 100
	c.LatencyMS = 1
	c.Manifest.Currency = "USD"
	c.Manifest.Costs.FundingPolicy = "explicit-zero"
	c.Manifest.Portfolio.K = 1
	c.Prices = runner.PriceStream{Source: name, TimeFrame: "event", Field: "close"}
	c.Snapshot.SourceVersions = map[string]string{name: "v1"}
	c.Snapshot.Schemas = map[string]string{name: "s1"}
	c.Snapshot.Universe = fcore.Universe{Version: "factor-only", Static: true, Tracked: []int32{2, 3}, Investable: []int32{2, 3}, Reference: []int32{2, 3}, Tradable: []int32{2, 3}, Evaluation: []int32{2, 3}}
	c.Snapshot.SIDMap = map[int32]string{2: "ASSET2/USD:USD", 3: "ASSET3/USD:USD"}
	c.Plan, err = fcore.New().Add("signal", fcore.Field(name, "integer", "event")).Compile()
	if err != nil {
		t.Fatal(err)
	}
	c.Combo = research.ComboSpec{Method: research.Fixed, Columns: []string{"signal"}, Weights: map[string]float64{"signal": 1}}
	c.Execution.StorePath = filepath.Join(dir, "ledger.db")
	c.Execution.SenderLeaseDir = filepath.Join(dir, "leases")
	c.Execution.Instruments = map[int32]ledger.Instrument{}
	exchange := &automaticMixedLiveExchange{legacyEntryExchange: legacyEntryExchange{liveEntryExchange: liveEntryExchange{trades: make(chan *banexg.MyTrade)}, positions: map[string]float64{}, orders: map[string]*banexg.Order{}, prices: map[string]float64{"ASSET1/USD:USD": 100, "ASSET2/USD:USD": 100, "ASSET3/USD:USD": 100}, books: map[string]int{}, cash: 1000}}
	for sid, symbol := range c.Snapshot.SIDMap {
		unit, e := mixedReplayInstrument(exchange, symbol, "USD")
		if e != nil {
			t.Fatal(e)
		}
		c.Execution.Instruments[sid] = unit
	}
	key := ledger.AccountKey{VenueSessionIdentity: dir, Account: "default", SettlementDomain: "USD"}
	binding := FactorLiveBinding{Account: key, Transport: &liveEntryTransport{key: key}, BootstrapCapital: true, Symbols: map[int32]*orm.Instrument{}, VerifyFunding: func(context.Context, string) (string, error) { return "flat-no-funding-fixture", nil }, Record: func(series *orm.DataSeries, received int64) (fstore.VersionRecord, error) {
		return fstore.VersionRecord{Series: *series, EventTime: series.EndMS, AvailableAt: series.EndMS, IngestedAt: received, Revision: 1, SourceVersion: "v1"}, nil
	}}
	for sid := int32(1); sid <= 3; sid++ {
		binding.Symbols[sid] = &orm.Instrument{ID: sid, Symbol: fmt.Sprintf("ASSET%d/USD:USD", sid), Scope: "mixedfixture", Kind: orm.KindPerp}
	}
	var callbacks atomic.Int32
	strat.RegisterStrategy("automatic-live-ts", func(*config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{
			Spec: strat.Spec{
				RunTimeFrames: []string{"1m"},
				WarmupNum:     1,
			},
			Handlers: strat.Handlers{
				OnDataSubs: func(job *strat.StratJob) []*series.DataSub {
					return []*series.DataSub{{Source: name, TimeFrame: "event", Ins: job.Ins, Fields: []string{"close", "integer", "nullable"}}}
				},
				OnData: func(job *strat.StratJob, event *strat.DataEvent) {
					if event.IsWarmUp {
						return
					}
					if _, ok := event.Raw("integer").(int64); !ok || event.Raw("nullable") != nil {
						t.Error("custom type/NULL changed")
					}
					if callbacks.Add(1) == 1 {
						if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "automatic-live", Amount: 1}); err != nil {
							t.Error(err)
						}
						if _, _, err := ords.ProcessJobOrders(job); err != nil {
							t.Error(err)
						}
					}
				},
			},
		}
	})
	t.Cleanup(func() { strat.UnregisterStrategy("automatic-live-ts") })
	sourceJoined := make(chan struct{})
	var output lockedBuffer
	err = datasource.RegisterDataSourceFactory(name, func() datasource.DataSource {
		return &legacyEntrySource{liveEntrySource: liveEntrySource{name: name}, run: func(sourceCtx context.Context, subs []*series.DataSub, sink datasource.DataSink) error {
			defer close(sourceJoined)
			bySID := map[int32]*series.DataSub{}
			for _, sub := range subs {
				bySID[sub.Ins.ID] = sub
			}
			if len(bySID) != 3 || bySID[1] == nil {
				return fmt.Errorf("external TS stream omitted: %+v", subs)
			}
			grid := (time.Now().UnixMilli()/100 - 2) * 100
			emit := func(sid int32, stamp int64, closed bool) error {
				return sink.Emit(bySID[sid], []*orm.DataRecord{{Sid: sid, TimeMS: stamp, EndMS: stamp, Closed: closed, Values: map[string]any{"close": 100.0, "integer": int64(sid), "nullable": nil}}})
			}
			if err := emit(1, grid, false); err != nil {
				return err
			}
			for _, sid := range []int32{2, 3} {
				if err := emit(sid, grid, true); err != nil {
					return err
				}
			}
			select {
			case <-time.After(3 * time.Millisecond):
			case <-sourceCtx.Done():
				return sourceCtx.Err()
			}
			for _, sid := range []int32{2, 3} {
				if err := emit(sid, time.Now().UnixMilli()-1, false); err != nil {
					return err
				}
			}
			// Both engines trade asynchronously (the Hub poll, the decision interval, the order latency): wait for
			// their effects at the venue instead of assuming they landed a few milliseconds after the last bar.
			var tsFilled, csFilled bool
			settled := time.NewTimer(8 * time.Second)
			defer settled.Stop()
			for {
				exchange.mu.Lock()
				tsFilled = exchange.positions["ASSET1/USD:USD"] != 0
				csFilled = exchange.positions["ASSET2/USD:USD"] != 0 && exchange.positions["ASSET3/USD:USD"] != 0
				exchange.mu.Unlock()
				if callbacks.Load() == 1 && tsFilled && csFilled && output.Len() != 0 {
					break
				}
				select {
				case <-time.After(5 * time.Millisecond):
				case <-settled.C:
					return fmt.Errorf("both engines did not execute: TS callbacks=%d ts=%v cs=%v output=%d", callbacks.Load(), tsFilled, csFilled, output.Len())
				case <-sourceCtx.Done():
					return sourceCtx.Err()
				}
			}
			cancel()
			<-sourceCtx.Done()
			return sourceCtx.Err()
		}}
	})
	if err != nil {
		t.Fatal(err)
	}
	sessionCtx, sessionCancel := context.WithCancel(context.Background())
	storage, _ := factorKlineStorageFixture(t, time.Now().UnixMilli()/60000*60000)
	session := &explicitEntrySession{process: runtimepkg.NewProcess(), runSpec: spec, ctx: sessionCtx, cancel: sessionCancel, live: fakeSoleVenue(exchange), hooks: LaunchHooks{Verify: skipAccountVerify}, storage: storage, netDisable: true}
	startupCalls := 0
	err = session.runFactorsLiveWithStartup(ctx, snapshot, []runner.Config{c}, binding, &output, func(_ context.Context, trader *runtimepkg.LiveShell) error {
		startupCalls++
		if len(trader.RuntimeDependencies().Strategies.CollectJobs()) != 1 {
			return fmt.Errorf("startup lacks actual TS job")
		}
		if _, ok := biz.GetOdMgr(trader.RuntimeDependencies().Trading, "default").(*ords.TSOrderMgr); !ok {
			return fmt.Errorf("the TS part of a mixed live account must use TSOrderMgr, got %T", biz.GetOdMgr(trader.RuntimeDependencies().Trading, "default"))
		}
		return nil
	})
	session.close()
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if startupCalls != 1 || callbacks.Load() != 1 {
		t.Fatal("mixed startup/callback lost", startupCalls, callbacks.Load())
	}
	for _, joined := range []<-chan struct{}{sourceJoined, socketJoined} {
		select {
		case <-joined:
		case <-time.After(time.Second):
			t.Fatal("live resource did not join")
		}
	}
	if binding.Legacy != nil || len(binding.AccountInstruments) != 0 {
		t.Fatal("mutated caller binding")
	}
}

func TestMixedLiveUnspecifiedTSPolicyRunsAllProductionAccounts(t *testing.T) {
	body := "config_version: 2\ntime_start: '20240101'\ntime_end: '20240102'\nenv: prod\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USD\naccounts: {a: {}, b: {}, disabled: {no_trade: true}}\nrun_policy:\n  - name: automatic-account-ts\n    run_timeframes: [1m]\n"
	spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, account := range []string{"a", "b"} {
		if len(mixedLivePolicies(spec, account)) != 1 {
			t.Fatalf("unspecified TS omitted account %s", account)
		}
	}
	if len(mixedLivePolicies(spec, "disabled")) != 0 {
		t.Fatal("TS selected disabled account")
	}
	for _, account := range []string{"a", "b"} {
		snapshot, err := spec.ForRuntime()
		if err != nil {
			t.Fatal(err)
		}
		cfg := mixedLiveAccountConfig(snapshot.View(), account, mixedLivePolicies(spec, account))
		if config.NewSpec(cfg).DefaultAccount() != account {
			t.Fatal("account identity collapsed to default")
		}
	}
}

func TestLiveRunPrecancelledOpensNoResources(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	spec, loadErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: timeSeriesExecutionYAML()}, false)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	started := false
	runErr := runTrade(ctx, RunOptions{}, spec, func(context.Context, *runtimepkg.LiveShell) error { started = true; return nil }, liveOptions{})
	if runErr == nil || !strings.Contains(runErr.Error(), context.Canceled.Error()) || started {
		t.Fatalf("cancelled run allocated account resources or started source: %v", runErr)
	}
}

// A mixed account shares one account quote source between the TS Hub manager and
// the factor runner. The factor runner requires a quote observed after its
// executable time (factor/runner/account_sink.go), so the mixed path must never
// install account.ReuseRecentQuotes as that source: the runtime registers the
// bridge's QuoteContext first and the first registration wins.
func TestMixedLiveQuoteSourceIsFresh(t *testing.T) {
	// Mixed accounts reuse account quotes (ReuseRecentQuotes); the factor runner
	// must mark its reads with its executable time so a reused quote observed
	// earlier is refetched (account.WithQuoteNotBefore).
	src, err := os.ReadFile("../factor/account/account_sink.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(src), "account.WithQuoteNotBefore(ctx, sp.ExecutableAt)") {
		t.Fatal("factor runner quote reads must carry their executable time")
	}
}

// Mixed accounts no longer build SharedOrderMgr in live: the runtime refuses the
// legacy bridge outside backtest mode.
func TestMixedLiveRejectsSharedOrderBridge(t *testing.T) {
	dir := t.TempDir()
	adapter, err := faccount.NewPaperAdapter(dnum.NewFromInt(1000), dnum.Zero, dnum.Zero)
	if err != nil {
		t.Fatal(err)
	}
	unit := ledger.Instrument{ID: "BTC/USD", Version: "v1", Valuation: "linear_perpetual", SettlementCurrency: "USD", QuantityStep: dnum.RequireFromString("0.1"), ContractSize: dnum.NewFromInt(1), PriceTick: dnum.NewFromInt(1), MoneyScale: 3}
	bridge := &biz.SharedOrderBridgeConfig{Version: "v1", Instruments: map[string]ledger.Instrument{unit.ID: unit}, Strategies: map[string]biz.SharedStrategyBinding{"ts": {ID: "ts", MaxNotional: dnum.NewFromInt(1)}}, Risk: ledger.PortfolioRisk{StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{"ts": dnum.NewFromInt(1)}}, IntentTTLMS: 1000, Quote: func(string, int64) (ledger.VisibleQuote, error) { return ledger.VisibleQuote{}, nil }}
	key := ledger.AccountKey{VenueSessionIdentity: dir, Account: "default", SettlementDomain: "USD"}
	p := runtimepkg.NewProcess()
	t.Cleanup(p.Close)
	_, err = p.NewRuntime(runtimepkg.Options{Mode: core.RunModeLive, Env: core.RunEnvProd, AccountOwnerKey: &key, SharedMarketData: true, SharedExecution: &exacct.SharedExecutionOptions{StorePath: filepath.Join(dir, "execution.db"), SenderLeaseDir: filepath.Join(dir, "leases"), Adapter: adapter, AuthoritativeSnapshot: true}, SharedOrderBridge: bridge})
	if err == nil || !strings.Contains(err.Error(), "backtest-only") {
		t.Fatalf("live SharedOrderBridge accepted: %v", err)
	}
}
