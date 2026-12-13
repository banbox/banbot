package trader

import (
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/rtenv"
)

func TestInitLocalOrderMgrUsesScopedBacktestStop(t *testing.T) {
	trader := newCompleteTraderForTest(t, &biz.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSpecWithDirs(&config.Config{Accounts: map[string]*config.AccountConfig{"default": {}}}, t.TempDir(), "")},
	})
	deps := trader.RuntimeDependencies()
	liveStopCalls := 0
	localStopCalls := 0
	deps.Core.SetStopAll(func() { liveStopCalls++ })
	orders.InitSimOrderMgr(deps, nil, false, func() { localStopCalls++ })

	odMgr, ok := deps.Trading.OrderManager("default").(*orders.SimBroker)
	if !ok {
		t.Fatalf("order manager type = %T, want *SimBroker", deps.Trading.OrderManager("default"))
	}
	odMgr.StopBacktest()
	if localStopCalls != 1 || liveStopCalls != 0 {
		t.Fatalf("stop calls local=%d live=%d, want 1/0", localStopCalls, liveStopCalls)
	}
}
