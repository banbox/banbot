package biz

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg/errs"
)

// ProcessJobOrders handles requests from asynchronous strategy callbacks using
// the job's own runtime. A job that is not bound to a runtime is rejected.
func ProcessJobOrders(job *strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error) {
	if job == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "strategy job is required")
	}
	if entered, exited, err, bound := engine.Of(job).ProcessRuntimeOrders(); bound {
		return entered, exited, err
	}
	return nil, nil, errs.NewMsg(core.ErrBadConfig, "strategy job of account %s is not bound to a runtime order processor", job.Account)
}

func bindRuntimeOrderProcessor(deps *RuntimeDeps) *errs.Error {
	if deps.Trading == nil || deps.DefaultAccount == "" {
		return nil
	}
	if err := bindRuntimeAccountMetrics(deps); err != nil {
		return err
	}
	bindStrategyBridge(deps)
	trading, defaultAccount := deps.Trading, deps.DefaultAccount
	return deps.Strategies.BindOrderProcessor(trading, defaultAccount, func(job *strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error) {
		account := job.Account
		if account == "" {
			account = defaultAccount
		}
		mgr := GetOdMgr(trading, account)
		if mgr == nil {
			return nil, nil, errs.NewMsg(core.ErrBadConfig, "runtime order manager is not available for account %s", account)
		}
		return mgr.ProcessOrders(job)
	})
}
