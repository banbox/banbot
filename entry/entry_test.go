package entry

import (
	"errors"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/live"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/sasha-s/go-deadlock"
)

// entryRuntimeIdentity is the explicit composition of a test runtime: its configuration, directories, active
// pairs and (optionally) the venue session of its one market.
type entryRuntimeIdentity struct {
	exchange banexg.BanExchange
	cfg      *config.Config
	dataDir  string
	pairs    []string
}

// newEntryRuntime is a test-only adapter building a Runtime from an explicit
// composition.
func newEntryRuntime(process *runtime.Process, mode string, startAt int64, id entryRuntimeIdentity) (*runtime.Runtime, *errs.Error) {
	cfg := id.cfg
	if cfg == nil {
		cfg = &config.Config{}
	}
	rt, err := process.NewRuntime(runtime.Options{
		Context: core.Ctx,
		Config:  cfg,
		DataDir: id.dataDir,
		Mode:    mode,
		Env:     core.RunEnv,
		StartAt: startAt,
		Markets: exg.MarketsOf(id.exchange),
		Storage: orm.CurrentStorage(),
		Pairs:   id.pairs,
	})
	if err != nil {
		return nil, errs.New(errs.CodeRunTime, err)
	}
	return rt, nil
}

func TestExecuteBackTestPropagatesRunFailure(t *testing.T) {
	want := errs.New(core.ErrRunTime, errors.New("prediction loop failed"))

	outDir, got := executeBackTest("report", func() *errs.Error { return want })

	if got != want {
		t.Fatalf("executeBackTest() error = %v, want %v", got, want)
	}
	if outDir != "" {
		t.Fatalf("executeBackTest() output = %q on failure, want empty", outDir)
	}
}

func TestExecuteBackTestReturnsReportPath(t *testing.T) {
	outDir, err := executeBackTest("report", func() *errs.Error { return nil })

	if err != nil {
		t.Fatalf("executeBackTest() error = %v, want nil", err)
	}
	if outDir != "report" {
		t.Fatalf("executeBackTest() output = %q, want report", outDir)
	}
}

func TestOpenExplicitEntrySessionDoesNotChangeProcessDeadlockOptions(t *testing.T) {
	previous := deadlock.Opts.Disable
	deadlock.Opts.Disable = true
	t.Cleanup(func() { deadlock.Opts.Disable = previous })

	session, _, err := openExplicitEntrySession(&config.CmdArgs{
		DeadLock:  true,
		DataDir:   t.TempDir(),
		NoDefault: true,
		ConfigData: `
name: isolated
env: dry_run
markets:
  crypto: {venue: binance, type: linear}
base_currency: USDT
time_start: "2024-01-01"
time_end: "2024-01-02"
pairs: [BTC]
accounts:
  default: {}
database:
  url: "postgresql://127.0.0.1:1/banbot"
  db_type: timescale
`,
	})
	if session != nil {
		t.Cleanup(session.close)
	}
	if session == nil && err == nil {
		t.Fatal("session construction returned neither a session nor an error")
	}
	if !deadlock.Opts.Disable {
		t.Fatal("runtime session changed the process-wide deadlock option")
	}
}

func TestNewEntryRuntimeUsesExplicitOptionsAndLifecycle(t *testing.T) {
	oldRunEnv, oldCtx := core.RunEnv, core.Ctx
	t.Cleanup(func() {
		core.RunEnv, core.Ctx = oldRunEnv, oldCtx
	})

	dataDir := t.TempDir()
	core.RunEnv = core.RunEnvTest
	// the venue session is explicit; the `markets` of the configuration name another venue
	identity := entryRuntimeIdentity{
		exchange: exg.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "explicitvenue", MarketType: banexg.MarketLinear}}),
		cfg: &config.Config{
			Env:     "config-env",
			Pairs:   []string{"configured-pair"},
			Markets: config.SingleMarket("crypto", "configvenue", banexg.MarketSpot),
		},
		dataDir: dataDir,
		pairs:   []string{},
	}

	process := runtime.NewProcess()
	rt, err := newEntryRuntime(process, core.RunModeLive, 123, identity)
	if err != nil {
		t.Fatal(err)
	}
	refs := rt.Core.MarketRefs()
	if rt.Core.RunMode != core.RunModeLive || rt.Core.RunEnv != core.RunEnvTest || len(refs) != 1 ||
		refs[0].DataVenue != "explicitvenue" || refs[0].TradeVenue != "explicitvenue" ||
		refs[0].Type != banexg.MarketLinear || len(rt.Core.Pairs) != 0 {
		t.Fatalf("runtime options were not explicit: %#v", rt.Core)
	}
	if rt.Config.DataDir != dataDir || rt.Config.View().Pairs[0] != "configured-pair" {
		t.Fatalf("runtime config snapshot = %#v", rt.Config)
	}
	rt.Batch.SetLastBatchMS(123)
	rt.Close()
	select {
	case <-rt.Done():
	default:
		t.Fatal("entry runtime was not closed")
	}
	if got := rt.Batch.LastBatchMS(); got != 0 {
		t.Fatalf("closed entry runtime batch timestamp = %d, want 0", got)
	}
}

func TestEntryRuntimesShareSessionProcess(t *testing.T) {
	identity := entryRuntimeIdentity{dataDir: t.TempDir()}

	process := runtime.NewProcess()
	first, err := newEntryRuntime(process, core.RunModeBackTest, 1, identity)
	if err != nil {
		t.Fatal(err)
	}
	second, err := newEntryRuntime(process, core.RunModeBackTest, 2, identity)
	if err != nil {
		first.Close()
		t.Fatal(err)
	}
	t.Cleanup(first.Close)
	t.Cleanup(second.Close)

	firstSID := first.Symbols.NextSID()
	secondSID := second.Symbols.NextSID()
	if first.Process != process || second.Process != process || secondSID != firstSID+1 {
		t.Fatalf("entry runtimes did not share process allocator: process=%p/%p/%p sid=%d/%d", process, first.Process, second.Process, firstSID, secondSID)
	}
}

func TestBacktestAndLiveRunnersUseIsolatedRuntimeDeps(t *testing.T) {
	identity := entryRuntimeIdentity{
		exchange: exg.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "test", MarketType: "spot"}}),
		dataDir:  t.TempDir(),
	}

	process := runtime.NewProcess()
	backtestRuntime, err := newEntryRuntime(process, core.RunModeBackTest, 100, identity)
	if err != nil {
		t.Fatal(err)
	}
	liveRuntime, err := newEntryRuntime(process, core.RunModeLive, 200, identity)
	if err != nil {
		backtestRuntime.Close()
		t.Fatal(err)
	}
	t.Cleanup(backtestRuntime.Close)
	t.Cleanup(liveRuntime.Close)

	backtestRunnerDeps := backtestRuntime.BizDeps()
	backtest, backtestErr := opt.NewBackTestLiteWithRuntimeDeps(backtestRunnerDeps, true, nil, nil, nil)
	if backtestErr != nil {
		t.Fatal(backtestErr)
	}
	liveRunnerDeps := liveRuntime.BizDeps()
	liveTrader, traderErr := live.NewCryptoTraderWithRuntimeDeps(liveRunnerDeps)
	if traderErr != nil {
		t.Fatal(traderErr)
	}
	backtestDeps := backtest.RuntimeDependencies()
	liveDeps := liveTrader.RuntimeDependencies()
	if backtestDeps.Core != backtestRuntime.Core || backtestDeps.Clock != backtestRuntime.Clock ||
		backtestDeps.Market != backtestRuntime.Market || backtestDeps.Batch != backtestRuntime.Batch ||
		backtestDeps.Symbols != backtestRuntime.Symbols {
		t.Fatal("backtest runner did not retain its runtime dependencies")
	}
	if liveDeps.Core != liveRuntime.Core || liveDeps.Clock != liveRuntime.Clock ||
		liveDeps.Market != liveRuntime.Market || liveDeps.Batch != liveRuntime.Batch ||
		liveDeps.Symbols != liveRuntime.Symbols {
		t.Fatal("live runner did not retain its runtime dependencies")
	}

	btc := &orm.Instrument{ID: 1, Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	backtestRuntime.Symbols.Cache(btc)
	if !backtest.FeedDataSeries(&orm.DataSeries{
		TimeMS: 300, TimeFrame: "1m", IsWarmUp: true,
		Ins: btc,
		Values: map[string]any{
			"open": 10.0, "high": 12.0, "low": 9.0, "close": 11.0, "volume": 1.0,
		},
	}) {
		t.Fatal("backtest runner rejected isolated runtime event")
	}
	if backtestRuntime.Clock.TimeMS() != 60_300 ||
		backtestRuntime.Market.Prices.GetLastBarPriceAt(1) != 11 ||
		backtestRuntime.Batch.LastBatchMS() != 60_300 {
		t.Fatal("backtest runner did not consume its typed clock, market, and batch state")
	}
	backtestRuntime.Clock.SetTimeMS(111)
	backtestRuntime.Core.BotRunning = false
	backtestRuntime.Core.CheckWallets = true
	backtestRuntime.Batch.SetLastBatchMS(333)
	if liveRuntime.Clock.TimeMS() == 111 || !liveRuntime.Core.BotRunning || liveRuntime.Core.CheckWallets ||
		liveRuntime.Market.Prices.GetLastBarPriceAt(1) != -1 || liveRuntime.Batch.LastBatchMS() != 0 {
		t.Fatal("backtest runtime state leaked into the live runner")
	}
	if backtest.TimeMS() != 111 || liveTrader.TimeMS() < 1_000_000_000_000 {
		t.Fatal("runners did not read their bound clocks")
	}
}
