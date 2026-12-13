package trader

import (
	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

func bindRuntimeOrderProcessor(deps *biz.RuntimeDeps) *errs.Error {
	if deps.Trading == nil || deps.DefaultAccount == "" {
		return nil
	}
	if err := bindRuntimeAccountMetrics(deps); err != nil {
		return err
	}
	orders.BindStrategyBridge(deps)
	trading, defaultAccount := deps.Trading, deps.DefaultAccount
	return deps.Strategies.BindOrderProcessor(trading, defaultAccount, func(job *strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error) {
		account := job.Account
		if account == "" {
			account = defaultAccount
		}
		mgr := biz.GetOdMgr(trading, account)
		if mgr == nil {
			return nil, nil, errs.NewMsg(core.ErrBadConfig, "runtime order manager is not available for account %s", account)
		}
		return mgr.ProcessOrders(job)
	})
}
