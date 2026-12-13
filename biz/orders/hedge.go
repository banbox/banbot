package orders

import (
	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/strat/engine"

	_ "embed"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// applyHedgeOff closes the opposite side of a one-way strategy when an entry
// fills. Execution-backed managers call it inside the callback's order-event
// scope so the close requests get event-derived command IDs.
func applyHedgeOff(job *strat.StratJob, od *ormo.InOutOrder, evt int) {
	if job == nil || job.Strat == nil || od == nil || !job.Strat.HedgeOff || evt != strat.OdChgEnterFill {
		return
	}
	CloseSideOrders(job, !od.Short)
}

// flushCallbackOrders submits requests a strategy queued inside OnOrderChange
// and finalises pair rotation, as the in-process subscription does. It must run
// outside the manager mutex. A recursive call while the job's drain loop is
// active returns immediately (BeginOrderProcessing) and the owner drains.
func flushCallbackOrders(deps *biz.RuntimeDeps, job *strat.StratJob, process func(*strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error)) {
	if job == nil || process == nil {
		return
	}
	requests := engine.Of(job).ExecutionSnapshot()
	if len(requests.Entrys) > 0 || len(requests.Exits) > 0 {
		if _, _, err := process(job); err != nil {
			log.Error("process orders fail", zap.Error(err))
		}
	}
	if deps != nil && engine.Of(job).PairRemovalPending() {
		engine.FinalizePairRotation(deps.Strategies, deps.Core)
	}
}

func CloseSideOrders(s *strat.StratJob, isShort bool) {
	snapshot := engine.Of(s).ExecutionSnapshot()
	var closeList = snapshot.LongOrders
	if isShort {
		closeList = snapshot.ShortOrders
	}
	if len(closeList) > 0 {
		for _, o := range closeList {
			if o.Status >= ormo.InOutStatusPartEnter && o.Status <= ormo.InOutStatusPartExit {
				_ = engine.Of(s).SubmitExit(&strat.ExitReq{
					Tag:     core.ExitTagHedgeOff,
					OrderID: o.ID,
					Force:   true,
					Log:     true,
				})
			}
		}
	}
}
