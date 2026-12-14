package entry

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// skipAccountVerify is the LaunchHooks.Verify substitute of tests whose
// exchange fakes have no account-access endpoint; they exercise ledger and
// quote wiring, not the account check, which is covered by this file and by the
// live package tests.
func skipAccountVerify(*biz.RuntimeDeps) error { return nil }

type deniedAccessExchange struct{ banexg.Venue }

func (deniedAccessExchange) LoadMarkets(bool, map[string]interface{}) (banexg.MarketMap, *errs.Error) {
	return nil, nil
}

func (deniedAccessExchange) FetchBalance(map[string]interface{}) (*banexg.Balances, *errs.Error) {
	return &banexg.Balances{}, nil
}

func (deniedAccessExchange) FetchAccountAccess(map[string]interface{}) (*banexg.AccountAccess, *errs.Error) {
	return &banexg.AccountAccess{TradeKnown: true, TradeAllowed: false}, nil
}

func TestProductionVerifierFailsClosedAndIsLiveVerifier(t *testing.T) {
	cfg := &config.AccountConfig{}
	err := (&Launcher{}).verify(&biz.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithEnv(core.EnvProd), core.WithMode(core.ModeLive)), Markets: fakeAccountMarkets(deniedAccessExchange{}, "", "acc"), Config: config.NewSpec(&config.Config{})},

		Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"acc": cfg}),
	})
	if err == nil || !strings.Contains(err.Error(), "acc") {
		t.Fatalf("a failed account check must be a startup error, got %v", err)
	}
	if cfg.NoTrade {
		t.Fatal("the embedded verifier must not rely on NoTrade")
	}
}

// unreachableEntryExchange is the fixture broker when its private endpoints cannot be reached.
type unreachableEntryExchange struct{ *liveEntryExchange }

func (unreachableEntryExchange) FetchBalance(map[string]any) (*banexg.Balances, *errs.Error) {
	return nil, errs.NewMsg(errs.CodeNetFail, "dial tcp: connection refused")
}

// The embedded launch runs the real account check (no Verify hook): a healthy account reaches the startup
// callback, and a venue that cannot be reached stops the launch at the verify stage, before the market sync, the
// account bring-up and any order path.
func TestEmbeddedLaunchRunsTheAccountCheckAndFailsClosed(t *testing.T) {
	reached := errors.New("startup reached")
	startup := func(context.Context, *runtimepkg.LiveShell) error { return reached }

	session, snapshot, c, binding, _ := timeSeriesAccountStartupFixture(t)
	session.hooks.Verify = nil
	if err := session.runTimeSeriesExecutionAccount(context.Background(), snapshot, c, binding, startup); !errors.Is(err, reached) {
		t.Fatalf("a healthy account must pass the real check and start: %v", err)
	}

	session, snapshot, c, binding, exchange := timeSeriesAccountStartupFixture(t)
	session.hooks.Verify = nil
	session.live = fakeSoleVenue(unreachableEntryExchange{exchange})
	var stages []Stage
	session.hooks.Trace = func(stage Stage) { stages = append(stages, stage) }
	err := session.runTimeSeriesExecutionAccount(context.Background(), snapshot, c, binding, startup)
	if err == nil || errors.Is(err, reached) || !strings.Contains(err.Error(), "live account check failed") {
		t.Fatalf("an unreachable venue must stop the launch, got %v", err)
	}
	if len(stages) == 0 || stages[len(stages)-1] != StageVerify {
		t.Fatalf("the launch must stop at the verify stage, stages = %v", stages)
	}
}

// An account bound to two market types of its venue never reaches a live runtime: one execution account drives
// one venue session, so the binding is refused before any robot starts (the account check itself covers every
// session of an account, see preflight.VerifyLiveAccounts).
func TestAccountOnTwoMarketTypesIsRefusedBeforeLaunch(t *testing.T) {
	linear, spot := &liveEntryExchange{}, &liveEntryExchange{}
	markets := &exgmarket.Markets{}
	markets.AddMarket(&exgmarket.MarketCtx{Label: "fut", Type: banexg.MarketLinear, Accounts: []string{"acc"}}, linear, linear)
	markets.AddMarket(&exgmarket.MarketCtx{Label: "spot", Type: banexg.MarketSpot, Accounts: []string{"acc"}}, spot, spot)
	cfg := &config.Config{Accounts: map[string]*config.AccountConfig{"acc": {Venue: "entrytest"}}}
	cfg.Env = core.RunEnvProd
	venue, err := resolveAccountVenue(cfg, markets, "acc")
	if err == nil || venue != nil || err.Code != errs.CodeNotSupport || !strings.Contains(err.Message(), "several sessions") {
		t.Fatalf("a two-type account must be refused, got %v %v", venue, err)
	}
}

// The robots of one run start concurrently: none goes past its account check before every account of the run
// passed its own, so an account never trades while the check of another can still fail (and stop the run).
func TestNoRobotStartsBeforeEveryAccountPassedItsCheck(t *testing.T) {
	reached := errors.New("startup reached")
	startup := func(context.Context, *runtimepkg.LiveShell) error { return reached }

	// the other account fails its check: this one passes its own and stops at the verify stage
	session, snapshot, c, binding, _ := timeSeriesAccountStartupFixture(t)
	session.verifyGate = newVerifyGate(2)
	var stages []Stage
	session.hooks.Trace = func(stage Stage) { stages = append(stages, stage) }
	if err := session.verifyGate.pass(context.Background(), false); err != nil {
		t.Fatalf("the failing account reports and does not wait: %v", err)
	}
	err := session.runTimeSeriesExecutionAccount(context.Background(), snapshot, c, binding, startup)
	if err == nil || errors.Is(err, reached) || !strings.Contains(err.Error(), "another account") {
		t.Fatalf("an account must not start when another failed its check, got %v", err)
	}
	if len(stages) == 0 || stages[len(stages)-1] != StageVerify {
		t.Fatalf("stages = %v, want to stop at verify", stages)
	}

	// the other account is still being checked: this one waits, and starts once it passed
	session, snapshot, c, binding, _ = timeSeriesAccountStartupFixture(t)
	gate := newVerifyGate(2)
	session.verifyGate = gate
	synced := make(chan struct{})
	realSync := session.hooks.Sync
	session.hooks.Sync = func(ctx context.Context, rt *runtimepkg.Runtime) *errs.Error {
		close(synced)
		if realSync != nil {
			return realSync(ctx, rt)
		}
		return session.syncRuntime(ctx, rt)
	}
	result := make(chan error, 1)
	go func() {
		result <- session.runTimeSeriesExecutionAccount(context.Background(), snapshot, c, binding, startup)
	}()
	select {
	case <-synced:
		t.Fatal("the robot went past the verify stage while another account was unchecked")
	case err := <-result:
		t.Fatalf("the robot ended while another account was unchecked: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	if err := gate.pass(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	if err := <-result; !errors.Is(err, reached) {
		t.Fatalf("every account passed: the robot must start, got %v", err)
	}

	// a cancelled run releases the waiters
	gate = newVerifyGate(2)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := gate.pass(ctx, true); !errors.Is(err, context.Canceled) {
		t.Fatalf("a cancelled run must release the gate, got %v", err)
	}
	var none *verifyGate
	if err := none.pass(context.Background(), true); err != nil {
		t.Fatalf("no gate: %v", err)
	}
}
