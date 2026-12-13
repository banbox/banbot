package trader

import (
	"fmt"
	"sync/atomic"

	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// ObserveLocalBacktestOrders attaches to the existing callbacks of a dedicated
// backtest runtime before its strategy subscriptions are registered.
func ObserveLocalBacktestOrders(deps *biz.RuntimeDeps, observe strat.FnOdChange) (func(), error) {
	if deps == nil || deps.Strategies == nil || deps.Trading == nil {
		return nil, fmt.Errorf("order lifecycle requires a local backtest runtime")
	}
	managers := deps.Trading.OrderManagersSnapshot()
	if len(managers) == 0 {
		return nil, fmt.Errorf("order lifecycle requires a local backtest order manager")
	}
	for _, manager := range managers {
		if o, ok := manager.(accountpkg.OrderObservable); !ok || !o.IsBacktest() {
			return nil, fmt.Errorf("order lifecycle is supported only by local backtest order managers")
		}
	}

	var active atomic.Bool
	active.Store(true)
	onOrderChange := func(account string, order *ormo.InOutOrder, event int) {
		if active.Load() {
			observe(account, order, event)
		}
	}
	restore := make([]func(), 0, len(managers))
	for account, manager := range managers {
		undo := manager.(accountpkg.OrderObservable).ObserveBacktestOrders(account, observe)
		deps.Strategies.AddOdSub(account, onOrderChange)
		restore = append(restore, undo)
	}
	return func() {
		// The registry and this inactive subscription expire with the runtime.
		active.Store(false)
		for _, reset := range restore {
			reset()
		}
	}, nil
}
