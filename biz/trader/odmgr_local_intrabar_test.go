package trader

import (
	"math"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rtenv"
)

func enableStrictHistoricalIntrabarTest(t *testing.T) {
	t.Helper()
	oldMode, oldData := testBackTest, testCfg
	t.Cleanup(func() {
		testBackTest, testCfg = oldMode, oldData
	})
	testBackTest = true
}

// intrabarMgrForTest binds a local manager to a snapshot of the run mode and
// configuration the test set so far; the legacy intrabar switch is read only
// from that binding.
func intrabarMgrForTest(t testing.TB) *orders.SimBroker {
	t.Helper()
	deps := processDepsForTest(t)
	mgr := &orders.SimBroker{EntryGate: orders.EntryGate{RuntimeCore: deps.Core}, Backtest: deps.Core.IsBacktest()}
	mgr.RuntimeCfg = orders.MakeRuntimeOrderConfig(deps, config.DefAcc)
	return mgr
}

func TestLegacyIntrabarRestoresHistoricalPricePath(t *testing.T) {
	enableStrictHistoricalIntrabarTest(t)
	bar := &orm.SeriesOHLCV{Open: 100, High: 110, Low: 90, Close: 105}

	testCfg.BTLegacyIntrabar = false
	currentPrice := intrabarMgrForTest(t).SimMarketPrice(bar, 0.1)
	testCfg.BTLegacyIntrabar = true
	legacyPrice := intrabarMgrForTest(t).SimMarketPrice(bar, 0.1)
	legacyRate := intrabarMgrForTest(t).SimMarketRate(bar, 95, true, true, 0)

	if math.Abs(legacyPrice-96.5) > 1e-12 {
		t.Fatalf("legacy price = %.12f, want 96.5", legacyPrice)
	}
	if math.Abs(legacyRate-5.0/35.0) > 1e-12 {
		t.Fatalf("legacy trigger rate = %.12f, want %.12f", legacyRate, 5.0/35.0)
	}
	if currentPrice == legacyPrice {
		t.Fatalf("current and legacy intrabar prices both = %.12f", currentPrice)
	}
}

func TestLegacyIntrabarMatchesHistoricalJob13Prices(t *testing.T) {
	enableStrictHistoricalIntrabarTest(t)

	entry := &orm.SeriesOHLCV{Open: 0.021696, High: 0.021858, Low: 0.021502, Close: 0.021551}
	exit := &orm.SeriesOHLCV{Open: 0.020683, High: 0.020779, Low: 0.020201, Close: 0.020485}
	testCfg.BTLegacyIntrabar = false
	if got := intrabarMgrForTest(t).SimMarketPrice(entry, 1.0/960.0); math.Abs(got-0.0216952928125) > 1e-15 {
		t.Fatalf("current entry price = %.15f, want %.15f", got, 0.0216952928125)
	}
	testCfg.BTLegacyIntrabar = true
	if got := intrabarMgrForTest(t).SimMarketPrice(entry, 1.0/960.0); math.Abs(got-0.021696590625) > 1e-15 {
		t.Fatalf("historical entry price = %.15f, want %.15f", got, 0.021696590625)
	}
	if got := intrabarMgrForTest(t).SimMarketPrice(exit, 1.0/960.0); math.Abs(got-0.0206839979166667) > 1e-15 {
		t.Fatalf("historical exit price = %.15f, want %.15f", got, 0.0206839979166667)
	}
}

func TestLegacyIntrabarFlagDoesNotAffectNonBacktestSimulation(t *testing.T) {
	enableStrictHistoricalIntrabarTest(t)
	bar := &orm.SeriesOHLCV{Open: 100, High: 110, Low: 90, Close: 105}

	testBackTest = false
	testCfg.BTLegacyIntrabar = false
	want := intrabarMgrForTest(t).SimMarketPrice(bar, 0.1)
	testCfg.BTLegacyIntrabar = true
	if got := intrabarMgrForTest(t).SimMarketPrice(bar, 0.1); got != want {
		t.Fatalf("non-backtest price = %.12f, want current semantics %.12f", got, want)
	}
}

func TestLocalOrderMgrIntrabarHelpersUseRuntimeMode(t *testing.T) {
	bar := &orm.SeriesOHLCV{Time: 1000, Open: 100, High: 110, Low: 90, Close: 105, Volume: 10}

	for _, test := range []struct {
		name             string
		backtest, legacy bool
		wantLegacy       bool
	}{
		{name: "runtime legacy", backtest: true, legacy: true, wantLegacy: true},
		{name: "runtime current", backtest: true, legacy: false},
		{name: "runtime live", backtest: false, legacy: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			state := core.NewStateWith(core.WithMode(core.ModeBy(test.backtest, false)))
			runtimeConfig := config.NewSnapshot(&config.Config{
				BTLegacyIntrabar: test.legacy,
				Accounts:         map[string]*config.AccountConfig{config.DefAcc: {}},
			})
			mgr := &orders.SimBroker{EntryGate: orders.EntryGate{RuntimeCore: state}, Backtest: state.IsBacktest()}
			mgr.RuntimeCfg = orders.MakeRuntimeOrderConfig(&biz.RuntimeDeps{
				Env: &rtenv.Env{Core: state, Config: runtimeConfig},
			}, config.DefAcc)

			wantPrice := orders.SimMarketPriceWithLegacy(bar, 0.1, test.wantLegacy)
			if got := mgr.SimMarketPrice(bar, 0.1); got != wantPrice {
				t.Fatalf("simMarketPrice = %.12f, want %.12f", got, wantPrice)
			}
			wantRate := orders.SimMarketRateWithLegacy(bar, 95, true, true, 0, test.wantLegacy)
			if got := mgr.SimMarketRate(bar, 95, true, true, 0); got != wantRate {
				t.Fatalf("simMarketRate = %.12f, want %.12f", got, wantRate)
			}

			gotBar := mgr.CutSeriesFromRate(bar, 60_000, 0.1)
			wantBar := orders.CutSeriesFromRateWithLegacy(bar, 60_000, 0.1, test.wantLegacy)
			if gotBar.Open != wantBar.Open || gotBar.High != wantBar.High || gotBar.Low != wantBar.Low ||
				gotBar.Time != wantBar.Time || gotBar.Volume != wantBar.Volume {
				t.Fatalf("cutSeriesFromRate = %#v, want %#v", gotBar, wantBar)
			}
		})
	}
}

func TestStopEntryTriggerPreservesModeSemantics(t *testing.T) {
	enableStrictHistoricalIntrabarTest(t)

	tests := []struct {
		name             string
		backtest, legacy bool
		isBuy            bool
		trigger          float64
		want             bool
	}{
		{"legacy buy crossed inside bar", true, true, true, 105, true},
		{"legacy buy gap already crossed", true, true, true, 85, true},
		{"legacy buy not reached", true, true, true, 115, false},
		{"legacy sell crossed inside bar", true, true, false, 95, true},
		{"legacy sell gap already crossed", true, true, false, 115, true},
		{"legacy sell not reached", true, true, false, 85, false},
		{"current buy gap remains pending", true, false, true, 85, false},
		{"current sell gap remains pending", true, false, false, 115, false},
		{"non-backtest buy gap remains pending", false, true, true, 85, false},
		{"non-backtest sell gap remains pending", false, true, false, 115, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			testBackTest = test.backtest
			testCfg.BTLegacyIntrabar = test.legacy
			if got := orders.StopEntryTriggeredWith(test.isBuy, test.trigger, 90, 110, intrabarMgrForTest(t).LegacyIntrabarEnabled()); got != test.want {
				t.Fatalf("triggered = %v, want %v", got, test.want)
			}
		})
	}
}

func TestLegacyEntryStopAlreadyCrossed(t *testing.T) {
	enableStrictHistoricalIntrabarTest(t)

	testCfg.BTLegacyIntrabar = true
	tests := []struct {
		name        string
		short       bool
		stop, price float64
		want        bool
	}{
		{"long already crossed", false, 90, 100, true},
		{"long equal remains pending like v0.2.22", false, 100, 100, false},
		{"long not crossed", false, 110, 100, false},
		{"short already crossed", true, 110, 100, true},
		{"short equal clears like v0.2.22", true, 100, 100, true},
		{"short not crossed", true, 90, 100, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := orders.LegacyEntryStopAlreadyCrossedWith(test.short, test.stop, test.price, intrabarMgrForTest(t).LegacyIntrabarEnabled()); got != test.want {
				t.Fatalf("crossed = %v, want %v", got, test.want)
			}
		})
	}

	testCfg.BTLegacyIntrabar = false
	if orders.LegacyEntryStopAlreadyCrossedWith(false, 90, 100, intrabarMgrForTest(t).LegacyIntrabarEnabled()) {
		t.Fatal("current backtests must retain current stop validation")
	}
	testCfg.BTLegacyIntrabar = true
	testBackTest = false
	if orders.LegacyEntryStopAlreadyCrossedWith(false, 90, 100, intrabarMgrForTest(t).LegacyIntrabarEnabled()) {
		t.Fatal("non-backtest simulation must retain current stop validation")
	}
}

func TestEntryInitPricePreservesLegacyPendingStops(t *testing.T) {
	enableStrictHistoricalIntrabarTest(t)

	testCfg.BTLegacyIntrabar = true
	for _, test := range []struct {
		name               string
		short              bool
		stop, limit, price float64
		want               float64
	}{
		{"long pending stop", false, 110, 0, 100, 100},
		{"long equal stop", false, 100, 0, 100, 100},
		{"short pending stop", true, 90, 0, 100, 100},
		{"long limit", false, 0, 90, 100, 90},
		{"short limit", true, 0, 110, 100, 110},
	} {
		t.Run("legacy_"+test.name, func(t *testing.T) {
			if got := orders.EntryInitPriceWith(test.short, test.stop, test.limit, test.price, intrabarMgrForTest(t).LegacyIntrabarEnabled()); got != test.want {
				t.Fatalf("init price = %v, want %v", got, test.want)
			}
		})
	}

	testCfg.BTLegacyIntrabar = false
	if got := orders.EntryInitPriceWith(false, 110, 0, 100, intrabarMgrForTest(t).LegacyIntrabarEnabled()); got != 110 {
		t.Fatalf("current long stop init price = %v, want 110", got)
	}
	if got := orders.EntryInitPriceWith(true, 90, 0, 100, intrabarMgrForTest(t).LegacyIntrabarEnabled()); got != 90 {
		t.Fatalf("current short stop init price = %v, want 90", got)
	}
}
