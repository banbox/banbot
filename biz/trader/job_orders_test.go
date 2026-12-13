package trader

import (
	"testing"

	acct "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

type jobOrderProcessorStub struct {
	acct.IOrderMgr
	jobs []*strat.StratJob
	err  *errs.Error
}

func (s *jobOrderProcessorStub) ProcessOrders(job *strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error) {
	s.jobs = append(s.jobs, job)
	return engine.Of(job).ExecutionSnapshot().LongOrders, engine.Of(job).ExecutionSnapshot().ShortOrders, s.err
}

func TestProcessJobOrdersRespectsRuntimeAccountOwnership(t *testing.T) {
	for i := 0; i < 2; i++ {
		deps := completeTraderDepsForTest(&biz.RuntimeDeps{
			Env: &rtenv.Env{},
		})
		manager := &jobOrderProcessorStub{err: errs.NewMsg(core.ErrBadConfig, "sentinel")}
		deps.Trading.SetOrderManager("same", manager)
		job := &strat.StratJob{Account: "same"}
		engine.Of(job).SetProjectedOrders([]*ormo.InOutOrder{{}}, nil)
		engine.Of(job).BindRuntimeState(deps.Strategies, deps.Core, deps.Clock)
		entered, _, err := orders.ProcessJobOrders(job)
		if err != manager.err || len(entered) != 1 || len(manager.jobs) != 1 || manager.jobs[0] != job {
			t.Fatalf("runtime %d did not use its manager", i)
		}
	}
	// A job that belongs to no runtime has no order manager to fall back to.
	job := &strat.StratJob{Account: "same"}
	if entered, exited, err := orders.ProcessJobOrders(job); err == nil || entered != nil || exited != nil {
		t.Fatalf("unbound job was processed: entered=%v exited=%v err=%v", entered, exited, err)
	}
}

func TestProcessJobOrdersRejectsMissingRuntimeManager(t *testing.T) {
	deps := completeTraderDepsForTest(&biz.RuntimeDeps{
		Env: &rtenv.Env{},
	})
	for _, state := range []*engine.State{deps.Strategies, engine.NewState()} {
		job := &strat.StratJob{Account: "same"}
		engine.Of(job).BindRuntimeState(state, deps.Core, deps.Clock)
		if _, _, err := orders.ProcessJobOrders(job); err == nil {
			t.Fatal("incomplete runtime accepted order processing")
		}
	}
	partial := &strat.StratJob{Account: "same"}
	engine.Of(partial).BindRuntimeMarket(deps.Market.Prices, deps.Clock)
	if _, _, err := orders.ProcessJobOrders(partial); err == nil {
		t.Fatal("partially bound runtime accepted order processing")
	}
	strat.AddStratGroup("jobprocessor-test", map[string]strat.FuncMakeStrat{
		"explicit": func(*config.RunPolicyConfig) *strat.TradeStrat { return &strat.TradeStrat{} },
	})
	partial = &strat.StratJob{Account: "same", Strat: engine.NewState().NewStrategy(&config.RunPolicyConfig{Name: "jobprocessor-test:explicit"})}
	if _, _, err := orders.ProcessJobOrders(partial); err == nil {
		t.Fatal("explicit strategy missing its job state accepted order processing")
	}
	if _, _, err := orders.ProcessJobOrders(nil); err == nil {
		t.Fatal("nil job accepted")
	}
}

func TestRuntimeOrderProcessorBindingRejectsDifferentRegistry(t *testing.T) {
	deps := completeTraderDepsForTest(&biz.RuntimeDeps{
		Env: &rtenv.Env{},
	})
	deps.Strategies, deps.Orders, deps.Trading = engine.NewState(), ormo.NewOrderState(), nil
	if err := BindRuntimeDeps(deps); err != nil {
		t.Fatal(err)
	}
	manager := &jobOrderProcessorStub{}
	deps.Trading = biz.NewTradingState()
	deps.Trading.SetOrderManager("same", manager)
	if err := BindRuntimeDeps(deps); err != nil {
		t.Fatalf("completing a previously missing registry failed: %v", err)
	}
	job := &strat.StratJob{Account: "same"}
	engine.Of(job).BindRuntimeState(deps.Strategies, deps.Core, deps.Clock)
	if _, _, err := orders.ProcessJobOrders(job); err != nil || len(manager.jobs) != 1 {
		t.Fatalf("completed runtime did not process the job: %v", err)
	}
	changedDeps := *deps
	changed := &changedDeps
	changed.Trading = biz.NewTradingState()
	if _, err := NewTrader(changed); err == nil {
		t.Fatal("constructing a trader with another account registry succeeded")
	}
	if err := BindRuntimeDeps(changed); err == nil {
		t.Fatal("replacing the bound account registry succeeded")
	}
	changedDeps = *deps
	changed = &changedDeps
	changed.DefaultAccount = "different"
	if _, err := NewTrader(changed); err == nil {
		t.Fatal("constructing a trader with another default account succeeded")
	}
	if err := BindRuntimeDeps(changed); err == nil {
		t.Fatal("changing the bound default account succeeded")
	}
	if _, _, err := orders.ProcessJobOrders(job); err != nil || len(manager.jobs) != 2 {
		t.Fatalf("rejected rebind changed the original processor: %v", err)
	}
}
