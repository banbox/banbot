package account

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

// OrderSubmitter takes the strategy's entry and exit requests.
type OrderSubmitter interface {
	EnterOrder(exs *orm.Instrument, tf string, req *strat.EnterReq) (*ormo.InOutOrder, *errs.Error)
	ExitOpenOrders(pairs string, req *strat.ExitReq) ([]*ormo.InOutOrder, *errs.Error)
	ExitOrder(od *ormo.InOutOrder, req *strat.ExitReq) (*ormo.InOutOrder, *errs.Error)
}

// BarProcessor is driven by the trader once per job and per series row.
type BarProcessor interface {
	ProcessOrders(job *strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error)
	UpdateByDataSeries(allOpens []*ormo.InOutOrder, evt *orm.DataSeries) *errs.Error
	OnEnvEnd(evt *orm.DataSeries) *errs.Error
}

// OrderCloser force-closes orders (expiry guard, pair removal, rolls) and releases the manager at the end.
type OrderCloser interface {
	ExitAndFill(orders []*ormo.InOutOrder, req *strat.ExitReq) *errs.Error
	CleanUp() *errs.Error
}

// IOrderMgr is the account order manager every runtime kind (SimBroker, HubOrderMgr, SharedOrderMgr) provides.
type IOrderMgr interface {
	OrderSubmitter
	BarProcessor
	OrderCloser
}

// OrderRelayer re-submits the open orders of another run (delayed-order relay of a backtest batch). It is not
// part of IOrderMgr: only the backtest driver and the account bridges' tests use it.
type OrderRelayer interface {
	RelayOrders(orders []*ormo.InOutOrder) *errs.Error
}

// SimOrderMgr is the simulation-only surface of SimBroker beyond IOrderMgr.
type SimOrderMgr interface {
	IOrderMgr
	OrderRelayer
}
