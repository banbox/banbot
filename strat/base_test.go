package strat

import (
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	ta "github.com/banbox/banta"
)

func TestStratJobCanOpenUsesRuntimeLocalMarket(t *testing.T) {
	spotCore := &core.State{}

	linear := &StratJob{rt: &jobRuntime{core: spotCore},

		Ins:          &orm.Instrument{Scope: "runtime-a", Kind: orm.KindPerp},
		MaxOpenShort: 0,
		CloseLong:    true,
		CloseShort:   true,
	}
	spot := &StratJob{
		Ins:          &orm.Instrument{Scope: "runtime-b", Kind: orm.KindSpot},
		MaxOpenShort: 0,
		CloseLong:    true,
		CloseShort:   true,
	}

	if !linear.CanOpen(true) {
		t.Fatal("linear runtime job inherited spot market from its runtime core")
	}
	if spot.CanOpen(true) {
		t.Fatal("spot runtime job allowed short opening")
	}
}

// Whether a job may sell short follows its own instrument, not the market name of its env or of the runtime core.
func TestStratJobCanOpenFollowsInstrumentNotEnvMarket(t *testing.T) {
	perp := &StratJob{rt: &jobRuntime{core: &core.State{}}, Ins: &orm.Instrument{Scope: "runtime", Kind: orm.KindPerp},
		Env: &ta.BarEnv{MarketType: banexg.MarketSpot}, CloseLong: true, CloseShort: true}
	if !perp.CanOpen(true) {
		t.Fatal("a perp instrument was treated as spot because of its env market")
	}
	spot := &StratJob{rt: &jobRuntime{core: &core.State{}}, Ins: &orm.Instrument{Scope: "runtime", Kind: orm.KindSpot},
		Env: &ta.BarEnv{MarketType: banexg.MarketLinear}, CloseLong: true, CloseShort: true}
	if spot.CanOpen(true) {
		t.Fatal("a spot instrument was allowed to short because of its env market")
	}

	// A zero-value job has no market at all: there is no process-wide market to inherit.
	if unbound := (&StratJob{}); !unbound.CanOpen(true) {
		t.Fatal("zero-value job cannot open")
	}
}

func TestStratJobCloseOrdersNilReq(t *testing.T) {
	job := &StratJob{}
	if err := job.closeOrders(nil); err == nil {
		t.Fatal("closeOrders(nil) must return an error")
	}
}

// A data-only job (OnData over a custom source) owns a BarEnv without kline series. Without a live price its
// current price is unknown, not a nil dereference of the missing close series.
func TestCurrentPriceOfDataOnlyJobWithoutPriceIsUnknown(t *testing.T) {
	job := &StratJob{Env: &ta.BarEnv{}}
	if got := job.currentPrice("buy"); got != -1 {
		t.Fatalf("price of a data-only job without a live price: %v", got)
	}
}
