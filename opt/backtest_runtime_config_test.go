package opt

import (
	"path/filepath"
	"strings"
	"testing"

	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
)

func TestExplicitBacktestUsesRuntimeOutputConfig(t *testing.T) {
	// the process directory is not the runtime's: the back-test must write under the runtime directory
	oldDataDir := config.DataDir
	t.Cleanup(func() { config.DataDir = oldDataDir })
	config.DataDir = t.TempDir()
	runtimeDir := t.TempDir()

	coreState, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(coreState.Close)
	coreState.SetMode(core.ModeBacktest)
	runtimeConfig := config.NewSpecWithDirs(&config.Config{
		TimeRange:    &config.TimeTuple{StartMS: 100, EndMS: 200},
		BaseCurrency: "USDT",
		BTStrict:     true,
		Accounts:     map[string]*config.AccountConfig{"default": {}},
	}, runtimeDir, "")
	deps := &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: coreState, Clock: btime.NewClockState(true, nil), Config: runtimeConfig, Symbols: catalog.NewCatalogForVenue("test"), Markets: exgmarket.MarketsOf(newBacktestRuntimeExchangeStub("test", "spot"))},
	}

	trader := newBacktestTraderForTest(t, deps)
	backtest, runErr := newBackTest(trader, nil, ModeFull, "", nil)
	if runErr != nil {
		t.Fatal(runErr)
	}
	t.Cleanup(func() { backtest.dp.Terminate() })

	hash, hashErr := runtimeConfig.View().HashCode()
	if hashErr != nil {
		t.Fatal(hashErr)
	}
	want := filepath.Join(runtimeDir, "backtest", hash)
	if backtest.OutDir != want {
		t.Fatalf("explicit backtest output directory = %q, want runtime directory %q", backtest.OutDir, want)
	}
	if got := backtest.runTimeRange(); got == nil || got.StartMS != 100 || got.EndMS != 200 {
		t.Fatalf("explicit backtest time range = %+v, want [100, 200]", got)
	}
	if !backtest.strictBacktest() {
		t.Fatal("explicit backtest did not use runtime strict mode")
	}
	result := &BTResult{}
	backtest.stoppedEarly = false
	backtest.BTResult = result
	backtest.normalizeBacktestResultRange()
	if result.StartMS != 100 || result.EndMS != 200 {
		t.Fatalf("normalized runtime result range = [%d, %d], want [100, 200]", result.StartMS, result.EndMS)
	}
}

func TestExplicitBacktestUsesRuntimeDownloadPolicy(t *testing.T) {
	coreState, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(coreState.Close)
	coreState.SetMode(core.ModeBacktest)
	runtimeConfig := config.NewSpecWithDirs(&config.Config{BTNoKlineDownload: true}, t.TempDir(), "")
	deps := &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: coreState, Config: runtimeConfig},
	}
	if backtestKlineDownloadAllowed(ModeFull, deps) {
		t.Fatal("explicit bt_no_kline_download was ignored")
	}
	if backtestKlineDownloadAllowed(ModeFull, nil) {
		t.Fatal("missing runtime dependencies enabled downloads")
	}
}

func TestExplicitPairRefreshRequiresRuntimeClock(t *testing.T) {
	deps := completeBacktestDepsForTest(&biz.RuntimeDeps{
		Env: &rtenv.Env{Markets: exgmarket.MarketsOf(newBacktestRuntimeExchangeStub("test", "spot"))},
	})
	deps.Clock = nil
	_, err := NewBackTestLite(deps, ModeTrial, nil, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "clock") {
		t.Fatalf("missing runtime clock error = %v", err)
	}
}

func TestExplicitPairRefreshRequiresOwnedOrderState(t *testing.T) {
	deps := completeBacktestDepsForTest(&biz.RuntimeDeps{
		Env: &rtenv.Env{Markets: exgmarket.MarketsOf(exgvenue.AsBanExchange(&banexg.Exchange{}))},
	})
	deps.Orders = nil
	_, err := NewBackTestLite(deps, ModeTrial, nil, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "order state") {
		t.Fatalf("missing runtime order state error = %v", err)
	}
}
