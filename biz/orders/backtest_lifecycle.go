package orders

import (
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

// observeBacktestOrders wraps the manager's enter/exit callbacks so observe sees every order event of the
// account; restore puts the original callbacks back.
func (o *SimBroker) ObserveBacktestOrders(account string, observe strat.FnOdChange) (restore func()) {
	afterEnter, afterExit := o.AfterEnter, o.AfterExit
	o.AfterEnter = func(order *ormo.InOutOrder) *errs.Error {
		if afterEnter != nil {
			if err := afterEnter(order); err != nil {
				return err
			}
		}
		observe(account, order, strat.OdChgEnter)
		return nil
	}
	o.AfterExit = func(order *ormo.InOutOrder) *errs.Error {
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
	return func() { o.AfterEnter, o.AfterExit = afterEnter, afterExit }
}
