package trader

import (
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg/errs"
)

// A stop-loss or take-profit on the wrong side refuses that entry only: the run goes on, the strategy is told
// and later orders still fill.
func TestBacktestWrongSideTriggerRejectsOnlyThatEntry(t *testing.T) {
	var rejected []strat.Rejection
	events := runEndStrategy(t, "bl:bad_trigger", func(s *strat.StratJob, n *int) {
		// one request per bar: a job queues only one entry of a direction on a bar. The protections are moved to
		// the wrong side after OpenOrder accepted the request, as a price move before placement would.
		price := s.Env.Close.Get(0)
		req := &strat.EnterReq{StratName: s.Strat.Name, LegalCost: 20}
		var bad func()
		switch *n {
		case 0:
			s.Strat.OnEvent = func(_ *strat.StratJob, e *strat.Event) {
				if e.Kind == strat.EvtOrderRejected {
					rejected = append(rejected, *e.Reject)
				}
			}
			req.Tag, bad = "bad_sl", func() { req.StopLoss = price * 1.5 }
		case 1:
			req.Tag, bad = "bad_tp", func() { req.TakeProfit = price * 0.5 }
		case 2:
			req.Tag, req.StopLoss, bad = "good", price*0.5, func() {}
		default:
			return
		}
		*n++
		if err := engine.Of(s).SubmitEnter(req); err != nil {
			t.Error(err)
		}
		bad()
	})
	filled := 0
	for _, e := range events {
		if e.chg == strat.OdChgEnterFill {
			filled++
		}
	}
	if len(rejected) != 2 || rejected[0].Reason != strat.RejectBadTrigger || !rejected[0].Enter || filled != 1 {
		t.Fatalf("filled=%d rejections=%+v events=%+v", filled, rejected, events)
	}
}

// CloseOrders of a maker limit that crosses becomes a stop-loss; on an unfilled entry it can be on the wrong
// side, which refuses that stop only.
func TestBacktestWrongSideExitStopDoesNotAbort(t *testing.T) {
	var rejected []strat.Rejection
	var exitErr *errs.Error
	runEndStrategy(t, "bl:bad_exit_trigger", func(s *strat.StratJob, n *int) {
		price := s.Env.Close.Get(0)
		if *n == 0 {
			*n++
			s.Strat.OnEvent = func(_ *strat.StratJob, e *strat.Event) {
				if e.Kind == strat.EvtOrderRejected {
					rejected = append(rejected, *e.Reject)
				}
			}
			_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "far", Short: true, Limit: price * 1.5, LegalCost: 20})
		} else if *n == 1 && len(s.Orders().List(0)) > 0 {
			*n++
			exitErr = engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "maker", Dirt: core.OdDirtShort,
				OrderType: core.OrderTypeLimitMaker, Limit: price * 1.2})
		}
	})
	if exitErr != nil || len(rejected) != 1 || rejected[0].Reason != strat.RejectBadTrigger || rejected[0].Enter {
		t.Fatalf("err=%v rejections=%+v", exitErr, rejected)
	}
}
