package trader

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

func TestObserveLocalBacktestOrdersUsesExistingCallbacks(t *testing.T) {
	deps := &biz.RuntimeDeps{
		Env:     &rtenv.Env{},
		Trading: biz.NewTradingState(), Strategies: &engine.State{}}
	manager := &orders.SimBroker{EntryGate: orders.EntryGate{RuntimeCore: core.NewStateWith(core.WithMode(core.ModeBacktest))}, Backtest: true}
	deps.Trading.SetOrderManager("test", manager)
	var observed []int
	manager.AfterEnter = func(*ormo.InOutOrder) *errs.Error {
		observed = append(observed, -1)
		return nil
	}
	stop, err := ObserveLocalBacktestOrders(deps, func(account string, _ *ormo.InOutOrder, event int) {
		if account != "test" {
			t.Errorf("account = %q", account)
		}
		observed = append(observed, event)
	})
	if err != nil {
		t.Fatal(err)
	}
	order := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1}}
	if err := manager.AfterEnter(order); err != nil {
		t.Fatal(err)
	}
	if err := manager.AfterExit(order); err != nil {
		t.Fatal(err)
	}
	order.Exit = &ormo.ExOrder{Status: ormo.OdStatusInit}
	if err := manager.AfterExit(order); err != nil {
		t.Fatal(err)
	}
	deps.Strategies.FireOdChange("test", order, strat.OdChgExitFill)
	stop()
	deps.Strategies.FireOdChange("test", order, strat.OdChgExitFill)
	if manager.AfterExit != nil {
		t.Fatal("exit callback was not restored")
	}
	if err := manager.AfterEnter(order); err != nil {
		t.Fatal(err)
	}
	want := []int{-1, strat.OdChgEnter, strat.OdChgExit, strat.OdChgExitFill, -1}
	if !slices.Equal(observed, want) {
		t.Fatalf("callbacks = %v, want %v", observed, want)
	}
}
