package trader

import (
	"math"
	"testing"

	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/sim"
	"github.com/banbox/banbot/orm"
)

func intrabarMgrForTest(t testing.TB) *orders.SimBroker {
	t.Helper()
	deps := processDepsForTest(t)
	mgr := &orders.SimBroker{EntryGate: orders.EntryGate{RuntimeCore: deps.Core}, Backtest: deps.Core.IsBacktest()}
	mgr.RuntimeCfg = orders.MakeRuntimeOrderConfig(deps, config.DefAcc)
	return mgr
}

func TestIntrabarPricePathFixedValues(t *testing.T) {
	oldMode := testBackTest
	t.Cleanup(func() { testBackTest = oldMode })
	testBackTest = true
	mgr := intrabarMgrForTest(t)

	bar := &orm.SeriesOHLCV{Open: 100, High: 110, Low: 90, Close: 105}
	if got := mgr.SimMarketPrice(bar, 0.1); math.Abs(got-101.75) > 1e-12 {
		t.Fatalf("price = %.12f, want 101.75", got)
	}
	if got := mgr.SimMarketRate(bar, 95, true, true, 0); math.Abs(got-11.0/42.5) > 1e-12 {
		t.Fatalf("trigger rate = %.12f, want %.12f", got, 11.0/42.5)
	}
	entry := &orm.SeriesOHLCV{Open: 0.021696, High: 0.021858, Low: 0.021502, Close: 0.021551}
	if got := mgr.SimMarketPrice(entry, 1.0/960.0); math.Abs(got-0.0216952928125) > 1e-15 {
		t.Fatalf("entry price = %.15f, want %.15f", got, 0.0216952928125)
	}
}

// The simulated price path is the same in a back-test and in a live simulation.
func TestIntrabarHelpersMatchProfile(t *testing.T) {
	bar := &orm.SeriesOHLCV{Time: 1000, Open: 100, High: 110, Low: 90, Close: 105, Volume: 10}
	var profile sim.OHLCProfile
	for _, backtest := range []bool{true, false} {
		oldMode := testBackTest
		testBackTest = backtest
		mgr := intrabarMgrForTest(t)
		testBackTest = oldMode
		if got, want := mgr.SimMarketPrice(bar, 0.1), profile.MarketPrice(bar, 0.1); got != want {
			t.Fatalf("backtest=%v price = %.12f, want %.12f", backtest, got, want)
		}
		if got, want := mgr.SimMarketRate(bar, 95, true, true, 0), profile.MarketRate(bar, 95, true, true, 0); got != want {
			t.Fatalf("backtest=%v rate = %.12f, want %.12f", backtest, got, want)
		}
		got, want := mgr.CutSeriesFromRate(bar, 60_000, 0.1), profile.CutBar(bar, 60_000, 0.1)
		if got.Open != want.Open || got.High != want.High || got.Low != want.Low || got.Time != want.Time || got.Volume != want.Volume {
			t.Fatalf("backtest=%v cut = %#v, want %#v", backtest, got, want)
		}
	}
}

func TestStopEntryTriggerStaysInsideBar(t *testing.T) {
	var profile sim.OHLCProfile
	for _, test := range []struct {
		name    string
		isBuy   bool
		trigger float64
		want    bool
	}{
		{"buy crossed inside bar", true, 105, true},
		{"buy gap remains pending", true, 85, false},
		{"buy not reached", true, 115, false},
		{"sell crossed inside bar", false, 95, true},
		{"sell gap remains pending", false, 115, false},
		{"sell not reached", false, 85, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := profile.StopEntryTriggered(test.isBuy, test.trigger, 90, 110); got != test.want {
				t.Fatalf("triggered = %v, want %v", got, test.want)
			}
		})
	}
}

func TestEntryInitPrice(t *testing.T) {
	for _, test := range []struct {
		name               string
		short              bool
		stop, limit, price float64
		want               float64
	}{
		{"long pending stop", false, 110, 0, 100, 110},
		{"short pending stop", true, 90, 0, 100, 90},
		{"long stop with better limit", false, 110, 105, 100, 105},
		{"long limit", false, 0, 90, 100, 90},
		{"short limit", true, 0, 110, 100, 110},
		{"long crossed stop", false, 90, 0, 100, 100},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := orders.EntryInitPrice(test.short, test.stop, test.limit, test.price); got != test.want {
				t.Fatalf("init price = %v, want %v", got, test.want)
			}
		})
	}
}
