package live

import (
	"context"
	"strings"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	trd "github.com/banbox/banbot/biz/trader"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg/errs"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	datasource "github.com/banbox/banbot/data/source"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg"
)

type testRuntimeLifecycle struct {
	ctx       context.Context
	cancel    context.CancelFunc
	exchange  banexg.BanExchange
	hooks     []func()
	waitHooks []func()
}

type runtimeDepsCallbackTracker struct{}

func (runtimeDepsCallbackTracker) EnterCallback() bool { return true }
func (runtimeDepsCallbackTracker) LeaveCallback()      {}

func completeLiveShellDepsForTest(deps *biz.RuntimeDeps) *biz.RuntimeDeps {
	if deps.Core == nil {
		deps.Core = &core.State{}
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
		deps.Symbols = ormCatalog.NewCatalog()
	}
	if deps.Markets.Len() == 0 {
		deps.Markets = exgmarket.MarketsOf(exgvenue.AsBanExchange(&banexg.Exchange{}))
	}
	if deps.DefaultAccount == "" {
		deps.DefaultAccount = "default"
	}
	if deps.Data == nil {
		deps.Data = data.NewRuntimeDeps(deps.Env, deps.Market, deps.Strategies, deps.Catalog, deps.Dump, deps.Callbacks)
	}
	return deps
}

// newLiveShellForTest constructs intentionally incomplete fixtures for
// lower-level lifecycle tests. Production callers use the fail-fast exported
// constructor.
func newLiveShellForTest(deps *biz.RuntimeDeps) *LiveShell {
	deps = completeLiveShellDepsForTest(deps)
	if err := trd.BindRuntimeDeps(deps); err != nil {
		panic(err)
	}
	traderState, err := trd.NewTrader(deps)
	if err != nil {
		panic(err)
	}
	trader := &LiveShell{Trader: traderState}
	bound := trader.RuntimeDependencies()
	trader.dataDeps = bound.DataDeps()
	return trader
}

func newBareLiveShellForTest() *LiveShell {
	return &LiveShell{Trader: trd.Trader{}}
}

func newBoundLiveShellForTest(lifecycle RuntimeLifecycle) *LiveShell {
	return bindShellRuntime(newBareLiveShellForTest(), lifecycle)
}

func newTestRuntimeLifecycle() *testRuntimeLifecycle {
	ctx, cancel := context.WithCancel(context.Background())
	return &testRuntimeLifecycle{ctx: ctx, cancel: cancel}
}

func (r *testRuntimeLifecycle) Context() context.Context {
	return r.ctx
}

func (r *testRuntimeLifecycle) Exchange() banexg.BanExchange {
	return r.exchange
}

func (r *testRuntimeLifecycle) OnClose(call func()) {
	if call != nil {
		r.hooks = append(r.hooks, call)
	}
}

func (r *testRuntimeLifecycle) OnCloseWait(call func()) {
	if call != nil {
		r.waitHooks = append(r.waitHooks, call)
	}
}

func (r *testRuntimeLifecycle) close() {
	r.cancel()
	for _, call := range r.hooks {
		call()
	}
}

func (r *testRuntimeLifecycle) closeAndWait() {
	r.close()
	for _, call := range r.waitHooks {
		call()
	}
}

func TestNewLiveShellOwnsBatchState(t *testing.T) {
	first := newBareLiveShellForTest()
	second := newBareLiveShellForTest()
	firstState := first.Trader.BatchState()
	secondState := second.Trader.BatchState()
	if firstState == nil || secondState == nil || firstState == secondState {
		t.Fatal("crypto traders must own distinct batch states")
	}
}

func TestRuntimeShutdownLifecycleOnCloseRunsOnce(t *testing.T) {
	lifecycle := newTestRuntimeLifecycle()
	trader := newBoundLiveShellForTest(lifecycle)
	shutdown := &runtimeShutdownLifecycle{owner: trader}
	var calls int
	shutdown.OnClose(func() { calls++ })

	lifecycle.closeAndWait()

	if calls != 1 {
		t.Fatalf("shutdown callback calls = %d, want 1", calls)
	}
}

func TestLiveShellExplicitRuntimeRejectsIncompleteWebAPIDeps(t *testing.T) {
	state, err := core.NewState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	cfg := &config.Config{
		Markets:      config.SingleMarket("crypto", "binance", banexg.MarketLinear),
		BaseCurrency: "USDT",
		APIServer:    &config.APIServerConfig{Enable: true},
	}
	snapshot := config.NewSpecWithDirs(cfg, t.TempDir(), "")
	trader := newLiveShellForTest(&biz.RuntimeDeps{
		Env: &rtenv.Env{Core: state, Config: snapshot},
	})
	// The starter receives the shell's runtime dependencies and its refusal is returned unchanged.
	var got *config.Spec
	err = trader.StartWebAPI(func(_ ShellLifecycle, deps *biz.RuntimeDeps) (SeriesPublisher, *errs.Error) {
		got = deps.Config
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime api requires core")
	})
	if err == nil || !strings.Contains(err.Error(), "runtime") || got != snapshot {
		t.Fatalf("StartWebAPI error = %v deps config = %p, want the starter refusal with the shell dependencies", err, got)
	}
}

func TestLiveShellWithRuntimeDepsRejectsMissingState(t *testing.T) {
	state, err := core.NewState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)
	if _, err := NewShell(&biz.RuntimeDeps{
		Env: &rtenv.Env{Core: state},
	}); err == nil ||
		!strings.Contains(err.Error(), "clock") {
		t.Fatalf("explicit live constructor error = %v, want missing-state error", err)
	}
}

func TestLiveShellWithRuntimeDepsRequiresCallbackOwnerLifecycle(t *testing.T) {
	rt, err := runtimepkg.NewProcess().NewRuntime(runtimepkg.Options{Config: &config.Config{}, Markets: exgmarket.MarketsOf(exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketLinear}}))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rt.Close)
	deps := rt.BizDeps()
	deps.Callbacks = runtimeDepsCallbackTracker{}
	if _, runErr := NewShell(deps); runErr == nil ||
		!strings.Contains(runErr.Error(), "callback owner") {
		t.Fatalf("explicit live constructor error = %v, want callback owner lifecycle", runErr)
	}
}

func TestLiveShellExplicitRuntimeRequiresMarketsInsteadOfGlobalFallback(t *testing.T) {
	deps := completeLiveShellDepsForTest(&biz.RuntimeDeps{
		Env: &rtenv.Env{},
	})
	deps.Markets = nil
	if _, err := NewShell(deps); err == nil || !strings.Contains(err.Error(), "markets") {
		t.Fatalf("explicit live constructor error = %v, want missing markets", err)
	}
}

func TestExplicitPairRefreshRequiresOwnedOrderState(t *testing.T) {
	deps := completeLiveShellDepsForTest(&biz.RuntimeDeps{
		Env: &rtenv.Env{Markets: exgmarket.MarketsOf(exgvenue.AsBanExchange(&banexg.Exchange{}))},
	})
	deps.Orders = nil
	_, err := NewShell(deps)
	if err == nil || !strings.Contains(err.Error(), "order state") {
		t.Fatalf("missing runtime order state error = %v", err)
	}
}

func TestLiveShellRuntimeDepsRetainOneSymbolState(t *testing.T) {
	symbols := ormCatalog.NewCatalog()
	catalog := datasource.NewDataSourceCatalog()
	callbacks := runtimeDepsCallbackTracker{}
	trader := newLiveShellForTest(&biz.RuntimeDeps{
		Env: &rtenv.Env{Symbols: symbols},

		Catalog: catalog, Callbacks: callbacks,
	})
	if trader.RuntimeDependencies() == nil || trader.RuntimeDependencies().Symbols != symbols {
		t.Fatal("crypto trader did not retain the supplied symbol state")
	}
	if trader.dataDeps.Symbols != symbols || trader.dataDeps.Catalog != catalog || trader.dataDeps.Callbacks != callbacks {
		t.Fatal("runtime data projection did not retain its catalog, callback tracker, and symbol state")
	}
}

func TestLiveShellRuntimeDepsValidationRejectsNilDeps(t *testing.T) {
	if err := validateShellRuntimeDeps(nil); err == nil || !strings.Contains(err.Error(), "runtime dependencies") {
		t.Fatalf("nil runtime deps validation error = %v, want missing runtime dependencies", err)
	}
}

func TestSendRuntimeMessageWithoutBoundNotifierIsNoOp(t *testing.T) {
	message := map[string]interface{}{"type": "exception", "status": "unbound"}
	sendRuntimeMessage(nil, message)
	sendRuntimeMessage(&biz.RuntimeDeps{
		Env: &rtenv.Env{},
	}, message)
}
