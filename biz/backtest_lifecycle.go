package biz

import (
	"fmt"
	"sync/atomic"

	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

// ObserveLocalBacktestOrders attaches to the existing callbacks of a dedicated
// backtest runtime before its strategy subscriptions are registered.
func ObserveLocalBacktestOrders(deps *RuntimeDeps, observe strat.FnOdChange) (func(), error) {
	if deps == nil || deps.Strategies == nil || deps.Trading == nil {
		return nil, fmt.Errorf("order lifecycle requires a local backtest runtime")
	}
	managers := deps.Trading.OrderManagersSnapshot()
	if len(managers) == 0 {
		return nil, fmt.Errorf("order lifecycle requires a local backtest order manager")
	}
	for _, manager := range managers {
		local, ok := manager.(*LocalOrderMgr)
		if !ok || !local.isBacktest() {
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
		local := manager.(*LocalOrderMgr)
		afterEnter, afterExit := local.afterEnter, local.afterExit
		local.afterEnter = func(order *ormo.InOutOrder) *errs.Error {
			if afterEnter != nil {
				if err := afterEnter(order); err != nil {
					return err
				}
			}
			observe(account, order, strat.OdChgEnter)
			return nil
		}
		local.afterExit = func(order *ormo.InOutOrder) *errs.Error {
			if afterExit != nil {
				if err := afterExit(order); err != nil {
					return err
				}
			}
			if order.Exit != nil && order.Exit.Status == ormo.OdStatusInit {
				observe(account, order, strat.OdChgExit)
			}
			return nil
		}
		deps.Strategies.AddOdSub(account, onOrderChange)
		restore = append(restore, func() {
			local.afterEnter, local.afterExit = afterEnter, afterExit
		})
	}
	return func() {
		// The registry and this inactive subscription expire with the runtime.
		active.Store(false)
		for _, reset := range restore {
			reset()
		}
	}, nil
}
