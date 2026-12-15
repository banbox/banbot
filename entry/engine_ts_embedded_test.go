package entry

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/series"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	datalive "github.com/banbox/banbot/data/live"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	hubpkg "github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/orm"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

func TestTimeSeriesExecutionRequiresExplicitLivePolicyBeforeIO(t *testing.T) {
	body := "time_start: '20240101'\ntime_end: '20240102'\nenv: prod\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USDT\nwallet_amounts: {USDT: 1000}\naccounts: {default: {}}\nrun_policy:\n  - name: ts-fixture\n    run_timeframes: [1m]\nexecution: {store: ledger.db}\n"
	spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := buildTimeSeriesLiveConfigs(spec); err == nil {
		t.Fatal("incomplete shared policy accepted")
	}
	err = runExplicitTradeSpecContext(context.Background(), RunOptions{}, spec, nil)
	if err == nil || !strings.Contains(err.Error(), "time-series execution") {
		t.Fatalf("shared preflight did not precede database/session I/O: %v", err)
	}
}

func timeSeriesExecutionYAML() string {
	return `time_start: '20240101'
time_end: '20240102'
env: prod
markets: {crypto: {venue: binance, type: linear}}
base_currency: USDT
wallet_amounts: {USDT: 1000}
pairs: ['BTC/USDT:USDT']
accounts: {default: {}}
run_policy:
  - name: ts-fixture
    run_timeframes: [1m]
execution:
  store: ledger.db
  sender_lease_dir: leases
  protection_mode: software
  funding_policy: required-stream
  margin_rate: '0.1'
  max_account_margin: '100'
  max_virtual_gross: '1000'
  strategy_gross_limit: '100'
  instruments:
    1: {id: 'BTC/USDT:USDT', version: v1, valuation: linear_perpetual, settlement_currency: USDT, quantity_step: '0.01', price_tick: '0.1', contract_size: '1', money_scale: 8}
`
}

func TestTimeSeriesExecutionBuildsExplicitAccountWithoutFactor(t *testing.T) {
	dir := t.TempDir()
	spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: dir, ConfigData: timeSeriesExecutionYAML()}, false)
	if err != nil {
		t.Fatal(err)
	}
	configs, buildErr := buildTimeSeriesLiveConfigs(spec)
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	c := configs["default"]
	if len(configs) != 1 || c.StrategyID != "" || c.InitialNAV != 1000 || c.Execution.StorePath != filepath.Join(dir, "ledger.db") || c.Snapshot.SIDMap[1] != "BTC/USDT:USDT" {
		t.Fatalf("account declaration changed or synthetic factor added: %+v", c)
	}
	if len(spec.Engines()) != 1 || spec.Engines()[0] != config.EngineTimeSeries {
		t.Fatal("input strategy engine changed")
	}
}

func TestTimeSeriesExecutionRejectsUnmigratedChoices(t *testing.T) {
	for _, change := range []struct{ name, from, to, reason string }{
		{"native", "protection_mode: software", "protection_mode: native", "protection_mode"},
		{"zero-limit", "max_virtual_gross: '1000'", "max_virtual_gross: '0'", "max_virtual_gross must be positive"},
		{"high-margin-rate", "margin_rate: '0.1'", "margin_rate: '2'", "margin_rate must be in (0, 1]"},
	} {
		t.Run(change.name, func(t *testing.T) {
			body := strings.Replace(timeSeriesExecutionYAML(), change.from, change.to, 1)
			spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}, false)
			if err != nil {
				if change.name == "native" && strings.Contains(err.Error(), "protection_mode") {
					return
				}
				t.Fatal(err)
			}
			if _, err := buildTimeSeriesLiveConfigs(spec); err == nil || !strings.Contains(err.Error(), change.reason) {
				t.Fatalf("unmigrated choice silently accepted: %v", err)
			}
		})
	}
}

func TestTimeSeriesExecutionDoesNotGuessCapital(t *testing.T) {
	body := "time_start: '20240101'\ntime_end: '20240102'\nenv: prod\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USDT\npairs: ['BTC/USDT:USDT']\naccounts: {default: {}}\nrun_policy:\n  - name: ts-fixture\n    run_timeframes: [1m]\nexecution: {store: ledger.db, sender_lease_dir: leases, margin_rate: '0.1', max_account_margin: '100', max_virtual_gross: '1000', strategy_gross_limit: '100', funding_policy: required-stream}\n"
	spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := buildTimeSeriesLiveConfigs(spec); err == nil || !strings.Contains(err.Error(), "capital") {
		t.Fatalf("missing explicit strategy capital not rejected: %v", err)
	}
}

func TestTimeSeriesExecutionOrderModeAndDefaultProtection(t *testing.T) {
	for _, tc := range []struct {
		name, fields string
		mode         ledger.OrderMode
		invalid      bool
	}{
		{name: "default"},
		{name: "local", fields: "  order_mode: local\n", mode: ledger.LocalFirst},
		{name: "exchange-first", fields: "  order_mode: exchange_first\n  near_limit_bps: '25'\n", mode: ledger.ExchangeFirst},
		{name: "native-preferred", fields: "  order_mode: local\n  protection_mode: native_preferred\n", mode: ledger.LocalFirst},
		{name: "invalid-mode", fields: "  order_mode: unknown\n", invalid: true},
		{name: "invalid-distance", fields: "  near_limit_bps: '-1'\n", invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := strings.Replace(timeSeriesExecutionYAML(), "  protection_mode: software\n", tc.fields, 1)
			spec, loadErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}, false)
			if loadErr != nil {
				if tc.invalid {
					return
				}
				t.Fatal(loadErr)
			}
			configs, err := buildTimeSeriesLiveConfigs(spec)
			if tc.invalid {
				if err == nil {
					t.Fatal("invalid order policy accepted")
				}
				return
			}
			if err != nil {
				t.Fatalf("omitted protection_mode rejected: %v", err)
			}
			if tc.name == "native-preferred" && configs["default"].Execution.ProtectionMode != ledger.NativePreferredProtection {
				t.Fatal("native protection policy lost during configuration decoding")
			}
			mode := configs["default"].Execution.OrderMode
			if tc.name == "default" {
				if mode != "" && mode != ledger.LocalFirst {
					t.Fatalf("default is not local-first: %q", mode)
				}
			} else if mode != tc.mode {
				t.Fatalf("order mode not propagated: got %q, want %q", mode, tc.mode)
			}
			if tc.name == "exchange-first" && !configs["default"].Execution.NearLimitBPS.Equal(dnum.NewFromInt(25)) {
				t.Fatal("near_limit_bps not propagated")
			}
		})
	}
}

// A plain bot configuration (no execution block) needs no explicit declaration: it passes the route and resolves to
// a complete account declaration. An explicit declaration that is wrong still fails before any session I/O.
func TestTimeSeriesProductionDerivesDeclarationWithoutLegacyFallback(t *testing.T) {
	body := strings.Split(timeSeriesExecutionYAML(), "execution:")[0]
	spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := timeSeriesLiveRoute(spec.View()); err != nil {
		t.Fatal(err)
	}
	configs, buildErr := buildTimeSeriesLiveConfigs(spec)
	if buildErr != nil || len(configs) != 1 {
		t.Fatalf("plain configuration was not derived: %v %v", configs, buildErr)
	}
	bad := strings.Replace(timeSeriesExecutionYAML(), "margin_rate: '0.1'", "margin_rate: '2'", 1)
	spec, err = config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: bad}, false)
	if err != nil {
		t.Fatal(err)
	}
	runErr := runExplicitTradeSpecContext(context.Background(), RunOptions{}, spec, nil)
	if runErr == nil || !strings.Contains(runErr.Error(), "margin_rate must be in (0, 1]") {
		t.Fatalf("invalid declaration reached session I/O: %v", runErr)
	}
}

func TestTimeSeriesDryRunRequiresHubDeclarationsWithoutLegacyFallback(t *testing.T) {
	for _, funding := range []string{"required-stream", "explicit-zero", "venue-rate"} {
		body := strings.Replace(timeSeriesExecutionYAML(), "env: prod", "env: dry_run", 1)
		body = strings.Replace(body, "funding_policy: required-stream", "funding_policy: "+funding, 1)
		spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}, false)
		if err != nil {
			t.Fatal(err)
		}
		configs, buildErr := buildTimeSeriesLiveConfigs(spec)
		if funding == "required-stream" {
			if buildErr == nil || !strings.Contains(buildErr.Error(), "dry_run funding_policy must be venue-rate") {
				t.Fatalf("dry_run silently omitted funding: %v", buildErr)
			}
			continue
		}
		if buildErr != nil || len(configs) != 1 || !timeSeriesUsesHub(spec, []string{"default"}) {
			t.Fatalf("dry_run did not select Hub: configs=%v err=%v", configs, buildErr)
		}
		embeddedBody := strings.Replace(body, "execution:\n", "execution:\n  live_provider: test-embedded-private\n", 1)
		embeddedSpec, loadErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: embeddedBody}, false)
		if loadErr != nil {
			t.Fatal(loadErr)
		}
		if err := runTrade(context.Background(), RunOptions{}, embeddedSpec, nil, liveOptions{}); err == nil || !strings.Contains(err.Error(), "embedded live adapters are forbidden") {
			t.Fatalf("dry_run reached a private embedded factory: %v", err)
		}
	}
	body := strings.Replace(strings.Split(timeSeriesExecutionYAML(), "execution:")[0], "env: prod", "env: dry_run", 1)
	spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}, false)
	if err != nil {
		t.Fatal(err)
	}
	configs, buildErr := buildTimeSeriesLiveConfigs(spec)
	if buildErr != nil || len(configs) != 1 || !timeSeriesUsesHub(spec, []string{"default"}) {
		t.Fatalf("a plain dry_run configuration did not resolve to a Hub account: %v %v", configs, buildErr)
	}
}

func TestFactorHubDryRunRejectsUnimplementedFundingBeforeIO(t *testing.T) {
	body := strings.Replace(timeSeriesExecutionYAML(), "env: prod", "env: dry_run", 1)
	spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}, false)
	if err != nil {
		t.Fatal(err)
	}
	c := runner.Config{
		AccountConfig: runner.AccountConfig{
			AccountID: "default",
		},
	}
	c.Manifest.Costs.FundingPolicy = "required-stream"
	if err := runLiveEngine(context.Background(), RunOptions{}, spec, factorEngine{}, nil, liveOptions{Configs: []runner.Config{c}, Provider: "", Out: nil}); err == nil || !strings.Contains(err.Error(), "requires funding_policy: explicit-zero") {
		t.Fatalf("dry_run silently dropped funding or reached IO: %v", err)
	}
}

func TestMixedSharedAccountRejectsUnmigratedTSChoicesBeforeBinding(t *testing.T) {
	for _, change := range []struct{ name, from, to, reason string }{
		{"root-leverage", "env: prod", "env: prod\nleverage: 5", "leverage"},
		{"account-leverage", "accounts: {default: {}}", "accounts: {default: {leverage: 5}}", "leverage"},
	} {
		t.Run(change.name, func(t *testing.T) {
			body := strings.Replace(timeSeriesExecutionYAML(), change.from, change.to, 1)
			spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}, false)
			if err != nil {
				t.Fatal(err)
			}
			session := &explicitEntrySession{runSpec: spec}
			// No snapshot, transport, or strategy factory is available: this guard
			// must fail before those resources or a custom binding are touched.
			// Declared leverage is applied by the Hub owner only: an embedded
			// provider (one that brings its own transport) must still refuse it.
			_, prepareErr := session.prepareMixedLiveBinding(nil, runner.Config{
				AccountConfig: runner.AccountConfig{
					AccountID: "default",
				},
			}, &FactorLiveBinding{Transport: venue.NewBanexgTransport(), TS: &FactorTSLiveBinding{}})
			if prepareErr == nil || !strings.Contains(prepareErr.Error(), change.reason) {
				t.Fatalf("unsafe mixed TS configuration reached binding: %v", prepareErr)
			}
		})
	}
}

func timeSeriesAccountStartupFixture(t *testing.T) (*explicitEntrySession, *config.Spec, runner.Config, FactorLiveBinding, *liveEntryExchange) {
	t.Helper()
	dir := t.TempDir()
	body := strings.ReplaceAll(timeSeriesExecutionYAML(), "USDT", "USD")
	spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: dir, ConfigData: body}, false)
	if err != nil {
		t.Fatal(err)
	}
	configs, buildErr := buildTimeSeriesLiveConfigs(spec)
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	c := configs["default"]
	c.Execution.StorePath = filepath.Join(dir, "nested", "account", "ledger.db")
	c.Execution.SenderLeaseDir = filepath.Join(dir, "nested", "leases")
	snapshot, snapshotErr := spec.ForRuntime()
	if snapshotErr != nil {
		t.Fatal(snapshotErr)
	}
	key := ledger.AccountKey{VenueSessionIdentity: dir, Account: c.AccountID, SettlementDomain: "USD"}
	exchange := &liveEntryExchange{trades: make(chan *banexg.MyTrade), cash: 1000}
	ctx, cancel := context.WithCancel(context.Background())
	session := &explicitEntrySession{process: runtimepkg.NewProcess(), runSpec: spec, ctx: ctx, cancel: cancel, live: fakeSoleVenue(exchange), hooks: LaunchHooks{Verify: skipAccountVerify}, netDisable: true}
	t.Cleanup(func() { session.close() })
	unit := c.Execution.Instruments[1]
	symbol := &orm.Instrument{ID: 1, Symbol: unit.ID, Scope: "entrytest", Kind: orm.KindPerp}
	bridge := &biz.SharedOrderBridgeConfig{
		Version: "v1", IntentTTLMS: 60000,
		Instruments: map[string]ledger.Instrument{unit.ID: unit},
		Strategies:  map[string]biz.SharedStrategyBinding{"ts-fixture": {ID: "current", MaxNotional: dnum.NewFromInt(100)}},
		Risk:        ledger.PortfolioRisk{MarginRate: c.Execution.MarginRate, MaxAccountMargin: c.Execution.MaxAccountMargin, MaxVirtualGross: c.Execution.MaxVirtualGross, StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{"current": c.Execution.StrategyGrossLimit}},
	}
	binding := FactorLiveBinding{
		Account: key, Transport: &liveEntryTransport{key: key}, Symbols: map[int32]*orm.Instrument{1: symbol}, BootstrapCapital: true,
		VerifyFunding: func(context.Context, string) (string, error) { return "verified-required-stream", nil },
		TS: &FactorTSLiveBinding{
			Bridge: bridge, capital: map[ledger.StrategyID]dnum.Dec{"current": dnum.NewFromInt(1000)},
			Jobs: []*strat.StratJob{{Account: c.AccountID, Ins: symbol, TimeFrame: "event", Strat: &strat.TradeStrat{
				Spec: strat.Spec{
					Name: "ts-fixture",
				},
			}}},
			Subscriptions: []*series.DataSub{{Source: "startup-fixture", Ins: symbol, TimeFrame: "event"}},
		},
	}
	return session, snapshot, c, binding, exchange
}

func TestTimeSeriesExecutionAccountInjectsQuoteAndCreatesLedgerParents(t *testing.T) {
	session, snapshot, c, binding, exchange := timeSeriesAccountStartupFixture(t)
	want := errors.New("startup reached")
	var stages []Stage
	verified := 0
	session.hooks.Trace = func(stage Stage) { stages = append(stages, stage) }
	session.hooks.Verify = func(*biz.RuntimeDeps) error { verified++; return nil }
	err := session.runTimeSeriesExecutionAccount(context.Background(), snapshot, c, binding, func(context.Context, *runtimepkg.LiveShell) error { return want })
	if !errors.Is(err, want) {
		t.Fatalf("account did not finish bootstrap/recovery and reach startup: %v", err)
	}
	if !slices.Equal(stages, launchOpenStages) || verified != 1 {
		t.Fatalf("embedded launch stages = %v verified = %d, want %v and one account check", stages, verified, launchOpenStages)
	}
	if binding.TS.Bridge.QuoteContext != nil || binding.TS.Bridge.Quote != nil {
		t.Fatal("startup mutated caller bridge instead of injecting SDK quote into a copy")
	}
	for _, path := range []string{c.Execution.StorePath, c.Execution.SenderLeaseDir} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("execution path was not created: %s: %v", path, err)
		}
	}
	if exchange.snapshots.Load() == 0 {
		t.Fatal("startup bypassed real account bootstrap/recovery")
	}
}

func TestTimeSeriesHubAccountStartsWithoutLocalExecutionOrPrivateIO(t *testing.T) {
	t.Run("startup failure", func(t *testing.T) { testTimeSeriesHubAccount(t, false) })
	t.Run("requested shutdown", func(t *testing.T) { testTimeSeriesHubAccount(t, true) })
}

type timeSeriesHubShutdownSource struct {
	liveEntrySource
	stop context.CancelFunc
	done chan struct{}
}

func (s *timeSeriesHubShutdownSource) SubscribeManaged(ctx context.Context, _ []*orm.Subscription, sink datasource.DataSink) (datalive.LiveSourceSubscription, error) {
	ctx, cancel := context.WithCancel(ctx)
	handle := &liveEntryHandle{cancel: cancel, done: s.done, failures: make(chan error)}
	go func() {
		defer close(s.done)
		if err := sink.(interface{ AwaitLiveReady(context.Context) error }).AwaitLiveReady(ctx); err == nil {
			s.stop()
		}
	}()
	return handle, nil
}

func testTimeSeriesHubAccount(t *testing.T, requestedStop bool) {
	session, snapshot, c, binding, exchange := timeSeriesAccountStartupFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	registry := &account.AccountRegistry{}
	owner, err := registry.Acquire(binding.Account)
	if err != nil {
		t.Fatal(err)
	}
	defer registry.Close()
	paper, err := venue.NewPaperAdapter(dnum.NewFromInt(1000), dnum.Zero, dnum.Zero)
	if err != nil {
		t.Fatal(err)
	}
	service, err := account.NewSharedAccount(owner, account.SharedExecutionOptions{Memory: true, Adapter: paper, AuthoritativeSnapshot: true})
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	borrow := service.Borrow()
	defer borrow.Release()
	if err := borrow.RegisterRiskPolicy("hub-v1", binding.TS.Bridge.Risk); err != nil {
		t.Fatal(err)
	}
	if err := borrow.BootstrapCapital(ctx, binding.TS.capital, time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	unit := c.Execution.Instruments[1]
	if err := borrow.RegisterAccountQuotes([]ledger.Instrument{unit}, func(_ context.Context, _ string, now int64) (ledger.VisibleQuote, error) {
		return ledger.VisibleQuote{Bid: dnum.NewFromInt(100), Ask: dnum.NewFromInt(100), AtMS: now, ReceivedMS: now, ValidUntilMS: now + 60000}, nil
	}, func() int64 { return time.Now().UnixMilli() }); err != nil {
		t.Fatal(err)
	}
	if err := borrow.Reconcile("ready", time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	hub, err := hub.NewHub(func(context.Context, hub.HubAccountRegistration) (hub.HubAccountBinding, error) {
		return hub.HubAccountBinding{Account: service, Shutdown: func() error { return nil }}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	dir, err := os.MkdirTemp("", "ban-ts-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "s")
	server, err := hubpkg.ListenHubUnix(socket, hub)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	client := hubpkg.NewHubClient(socket)
	defer client.Close()
	if err := client.Register(ctx, hubpkg.HubAccountRegistration{Account: binding.Account, Env: "prod", Configuration: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	want := errors.New("remote startup reached")
	if requestedStop {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		feedDone := make(chan struct{})
		go func() {
			defer close(feedDone)
			conn, err := listener.Accept()
			if err == nil {
				defer conn.Close()
				_, _ = io.Copy(io.Discard, conn)
			}
		}()
		defer func() {
			_ = listener.Close()
			<-feedDone
		}()
		cfg := snapshot.View().Clone()
		cfg.SpiderAddr = listener.Addr().String()
		snapshot = config.NewSpecWithDirs(cfg, snapshot.DataDir(), snapshot.StrategyDir(), snapshot.Location())
		stopCtx, stop := context.WithCancel(ctx)
		defer stop()
		ctx = stopCtx
		source := &timeSeriesHubShutdownSource{
			liveEntrySource: liveEntrySource{name: "startup-fixture"},
			stop:            stop,
			done:            make(chan struct{}),
		}
		binding.Sources = []datasource.DataSource{source}
		want = nil
		defer func() {
			select {
			case <-source.done:
			default:
				t.Error("shutdown returned before joining the source")
			}
		}()
	}
	var stages []Stage
	session.hooks.Trace = func(stage Stage) { stages = append(stages, stage) }
	session.hooks.Verify = func(*biz.RuntimeDeps) error {
		t.Error("a Hub robot holds no credentials and must not run the account check")
		return nil
	}
	err = session.runTimeSeriesHubAccount(ctx, snapshot, c, binding, client, func(_ context.Context, trader *runtimepkg.LiveShell) error {
		return want
	})
	if !errors.Is(err, want) {
		t.Fatalf("remote account returned %v, want %v", err, want)
	}
	if !slices.Equal(stages, launchOpenStages) {
		t.Fatalf("Hub launch stages = %v, want %v", stages, launchOpenStages)
	}
	if exchange.snapshots.Load() != 0 {
		t.Fatal("robot queried private exchange inventory")
	}
	if _, err := os.Stat(c.Execution.StorePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("robot created execution ledger", err)
	}
}

func TestTimeSeriesExecutionAccountValidatesRestoredBindingsBeforeRecovery(t *testing.T) {
	for _, scenario := range []string{"removed-strategy", "declared-without-job", "changed-instrument"} {
		t.Run(scenario, func(t *testing.T) {
			session, snapshot, c, binding, exchange := timeSeriesAccountStartupFixture(t)
			unit := c.Execution.Instruments[1]
			strategy := ledger.StrategyID("current")
			reason := "restored contributor has no configured live job"
			switch scenario {
			case "removed-strategy":
				strategy = "removed"
			case "declared-without-job":
				strategy = "unused"
				binding.TS.Bridge.Strategies["unused"] = biz.SharedStrategyBinding{ID: strategy, MaxNotional: dnum.NewFromInt(100)}
				binding.TS.Bridge.Risk.StrategyGrossLimits[strategy] = dnum.NewFromInt(100)
			case "changed-instrument":
				unit.Version = "old-version"
				reason = "restored account instrument mapping missing or changed"
			}
			if err := os.MkdirAll(filepath.Dir(c.Execution.StorePath), 0755); err != nil {
				t.Fatal(err)
			}
			store, err := store.OpenStoreWithLeaseDir(c.Execution.StorePath, binding.Account, c.Execution.SenderLeaseDir)
			if err != nil {
				t.Fatal(err)
			}
			plan := ledger.Plan{ID: "persisted-plan", Sequence: 1, DecisionMS: 1, ExpiresMS: 2, Instruments: []ledger.Instrument{unit}, Targets: []ledger.ExecutableTarget{{Strategy: strategy, Lot: "old-lot", Instrument: unit.ID, SignedSteps: 1}}}
			if err := store.SavePlan(context.Background(), plan); err != nil {
				store.Close()
				t.Fatal(err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			started := false
			err = session.runTimeSeriesExecutionAccount(context.Background(), snapshot, c, binding, func(context.Context, *runtimepkg.LiveShell) error { started = true; return nil })
			if err == nil || !strings.Contains(err.Error(), reason) {
				t.Fatalf("restored mismatch was not rejected before recovery: %v", err)
			}
			if started || exchange.snapshots.Load() != 0 {
				t.Fatal("invalid restored binding reached account bootstrap, reconciliation or startup")
			}
		})
	}
}

// fatal_stop is served by the execution account loss circuit breaker, so the
// entry must accept it instead of rejecting it as an unmigrated choice.
func TestTimeSeriesExecutionAcceptsFatalStop(t *testing.T) {
	body := strings.Replace(timeSeriesExecutionYAML(), "env: prod", "env: prod\nfatal_stop: {'60': 0.1}\nfatal_stop_hours: 4", 1)
	spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := buildTimeSeriesLiveConfigs(spec); err != nil {
		t.Fatalf("fatal_stop must be accepted: %v", err)
	}
}

// Declared leverage is part of the Hub account registration, so the entry
// accepts it and the robot declares it on every account instrument.
func TestTimeSeriesExecutionDeclaresAccountLeverage(t *testing.T) {
	// leverage 5 needs margin_rate >= 1/5 (the Hub checks the same)
	timeSeriesYAML := strings.Replace(timeSeriesExecutionYAML(), "margin_rate: '0.1'", "margin_rate: '0.2'", 1)
	body := strings.Replace(timeSeriesYAML, "env: prod", "env: prod\nleverage: 5", 1)
	spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := buildTimeSeriesLiveConfigs(spec); err != nil {
		t.Fatalf("declared leverage must be accepted: %v", err)
	}
	body = strings.Replace(timeSeriesYAML, "accounts: {default: {}}", "accounts: {default: {leverage: 5}}", 1)
	if spec, err = config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}, false); err != nil {
		t.Fatal(err)
	}
	if _, err := buildTimeSeriesLiveConfigs(spec); err != nil {
		t.Fatalf("account-level declared leverage must be accepted: %v", err)
	}
	for _, tc := range []struct {
		root, account float64
		want          int
		bad           bool
	}{
		{0, 0, 0, false}, {5, 0, 5, false}, {5, 3, 3, false}, {2.5, 0, 0, true}, {0, 200, 0, true}, {0.5, 0, 0, true},
	} {
		cfg := &config.Config{Leverage: tc.root, Accounts: map[string]*config.AccountConfig{"default": {Leverage: tc.account}}}
		got, err := declaredAccountLeverage(cfg, "default")
		if (err != nil) != tc.bad || got != tc.want {
			t.Fatalf("root=%v account=%v: got %d err=%v", tc.root, tc.account, got, err)
		}
	}
}
