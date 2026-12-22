package trader

import (
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg/errs"
)

// A stop-loss or take-profit set on a position that is already beyond it exits at market on the next bar.
func TestBacktestCrossedProtectionExitsAtMarket(t *testing.T) {
	for _, tc := range []struct {
		name, tag string
		set       func(od *ormo.InOutOrder, price float64) error
	}{
		{"bl:crossed_sl", core.ExitTagStopLoss, func(od *ormo.InOutOrder, price float64) error {
			if err := od.SetStopLoss(&ormo.ExitTrigger{Price: price * 1.5}); err != nil {
				return err
			}
			return nil // a typed nil *errs.Error would not be a nil error
		}},
		{"bl:crossed_tp", core.ExitTagTakeProfit, func(od *ormo.InOutOrder, price float64) error {
			if err := od.SetTakeProfit(&ormo.ExitTrigger{Price: price * 0.5}); err != nil {
				return err
			}
			return nil
		}},
	} {
		var setErr error
		events := runEndStrategy(t, tc.name, func(s *strat.StratJob, n *int) {
			if *n == 0 {
				*n++
				_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "long", LegalCost: 20})
				return
			}
			for _, od := range s.Orders().List(0) {
				if od.Status == ormo.InOutStatusFullEnter && *n == 1 {
					*n++
					setErr = tc.set(od, s.Env.Close.Get(0))
				}
			}
		})
		got := 0
		for _, e := range events {
			if e.chg == strat.OdChgExitFill && e.tag == tc.tag {
				got++
			}
		}
		if setErr != nil || got != 1 {
			t.Errorf("%s: err=%v %s exits=%d events=%+v", tc.name, setErr, tc.tag, got, events)
		}
	}
}

// A Stop entry whose trigger is already reached fills as a market order, even with a take-profit the market passed.
func TestBacktestCrossedStopEntryFillsAtMarket(t *testing.T) {
	var submitErr *errs.Error
	var stop float64
	events := runEndStrategy(t, "bl:crossed_entry", func(s *strat.StratJob, n *int) {
		if *n == 0 {
			*n++
			stop = s.Env.Close.Get(0) * 0.5
			submitErr = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "breakout", Stop: stop, TakeProfit: stop * 1.2, LegalCost: 20})
		}
	})
	filled, tookProfit := false, false
	for _, e := range events {
		filled = filled || e.chg == strat.OdChgEnterFill
		tookProfit = tookProfit || e.chg == strat.OdChgExitFill && e.tag == core.ExitTagTakeProfit
	}
	if submitErr != nil || !filled || !tookProfit {
		t.Fatalf("err=%v events=%+v", submitErr, events)
	}
}
