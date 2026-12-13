package orders

import (
	"fmt"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/sim"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/banbox/banexg/utils"
)

// ExitTagDataGap tags orders force-closed because the symbol's kline series has a hole (bt_gap_bars).
const ExitTagDataGap = "data_gap"

// ExitTagDelist tags orders force-closed at the end of a backtest because the symbol's kline data had already
// ended long before (delisted / data ends): closed at the last bar's close, slippage included.
const ExitTagDelist = "delist"

const defaultGapMinHours = sim.DefaultGapMinHours

// barGapExceeded reports whether the distance between the end of the previous bar (prevStopMS) and the start of
// the new bar (curStartMS) is a data hole: more than gapBars periods AND more than minHours hours.
// gapBars <= 0 disables the check. Returns the missing duration in ms.
func BarGapExceeded(prevStopMS, curStartMS, tfMS int64, gapBars int, minHours float64) (int64, bool) {
	if gapBars <= 0 || prevStopMS <= 0 || tfMS <= 0 || curStartMS <= prevStopMS {
		return 0, false
	}
	if minHours <= 0 {
		minHours = defaultGapMinHours
	}
	miss := curStartMS - prevStopMS
	if miss <= int64(gapBars)*tfMS || float64(miss) <= minHours*3600*1000 {
		return miss, false
	}
	return miss, true
}

// barGapExceededOn is barGapExceeded for an instrument with a trading calendar: only the bars the calendar
// expects between the previous bar and the new one count against gapBars, so a break, a night, a weekend or a
// holiday is never a hole, while missing bars inside sessions are. On a calendar expanded from session
// templates (holidays unknown) a trading day that is missing as a whole does not count either. The hole must
// still last longer than minHours of wall-clock time. curMS is the label of the new bar, or the current time
// when no bar has arrived (delisting check). Returns the missing trading time in ms (missing bars * tfMS).
// Around the clock it is barGapExceeded.
func BarGapExceededOn(cal *calendar.Calendar, prevStopMS, curMS, tfMS int64, gapBars int, minHours float64) (int64, bool) {
	if cal.Full() {
		return BarGapExceeded(prevStopMS, curMS, tfMS, gapBars, minHours)
	}
	if gapBars <= 0 || prevStopMS <= 0 || tfMS <= 0 || curMS <= prevStopMS {
		return 0, false
	}
	if minHours <= 0 {
		minHours = defaultGapMinHours
	}
	// Labels from the first bar that was not complete at prevStopMS up to the bar that is forming at curMS.
	bars := orm.MissingBars(cal, tfMS, cal.Bind(tfMS).Align(prevStopMS), cal.Bind(tfMS).Align(curMS))
	miss := int64(bars) * tfMS
	if bars <= gapBars || float64(curMS-prevStopMS) <= minHours*3600*1000 {
		return miss, false
	}
	return miss, true
}

// delistedOrders returns the open orders whose symbol's data ended before atMS by more than the data-gap
// thresholds (bt_gap_bars periods of the order's timeframe AND bt_gap_min_hours). Same rule as barGapExceeded:
// a hole that never ends is a delisting. Backtest only; disabled with bt_gap_bars <= 0.
func (o *SimBroker) DelistedOrders(atMS int64) []*ormo.InOutOrder {
	if !o.IsBacktest() {
		return nil
	}
	gapBars, minHours := o.RuntimeCfg.gapBars, o.RuntimeCfg.gapMinHours
	if gapBars <= 0 {
		return nil
	}
	openOds, lock := o.OpenOrders()
	lock.Lock()
	all := ExecutionOpenOrders(openOds, o.ExecutionDeps())
	lock.Unlock()
	var hold []*ormo.InOutOrder
	for _, od := range all {
		if od.Status >= ormo.InOutStatusFullExit {
			continue
		}
		last := o.lastBarTime(int32(od.Sid))
		if last <= 0 {
			continue
		}
		tfMS := int64(utils.TFToSecs(od.Timeframe)) * 1000
		var cal *calendar.Calendar // nil = around the clock
		if o.Symbols != nil {
			if ins := o.Symbols.BySID(int32(od.Sid)); ins != nil {
				cal = ins.Calendar()
			}
		}
		if _, hit := BarGapExceededOn(cal, last, atMS, tfMS, gapBars, minHours); hit {
			hold = append(hold, od)
		}
	}
	return hold
}

// exitDelisted closes positions of symbols whose data ended long before the backtest end at their last bar's
// close (+slippage) with exit tag "delist", so a dead coin is neither held at a stale price until the end
// (bot_stop, looks like a hold) nor excluded: delisted coins stay in the sample. It runs first in CleanUp.
func (o *SimBroker) ExitDelisted() *errs.Error {
	return o.exitDelistedAt(o.priceNow())
}

// delistSweepEveryMS throttles the in-run delist sweep (simulated time).
const delistSweepEveryMS = 6 * 3600 * 1000

// sweepDelisted (066) is the in-run counterpart of the CleanUp delist exit: called on every new bar, at most once
// per delistSweepEveryMS of simulated time, it closes positions whose symbol's data ended (gap > bt_gap_bars
// periods and > bt_gap_min_hours) as of atMS. The fill time is the symbol's last valid bar, so margin and
// max_open_orders slots are released when the data ended rather than at the backtest end.
func (o *SimBroker) SweepDelisted(atMS int64) *errs.Error {
	if atMS-o.LastDelistSweepMS < delistSweepEveryMS {
		return nil
	}
	o.LastDelistSweepMS = atMS
	return o.exitDelistedAt(atMS)
}

func (o *SimBroker) exitDelistedAt(atMS int64) *errs.Error {
	hold := o.DelistedOrders(atMS)
	if len(hold) == 0 {
		return nil
	}
	req := &strat.ExitReq{Tag: ExitTagDelist, Dirt: core.OdDirtBoth, Force: true}
	if err := o.ExitAndFill(hold, req); err != nil {
		return err
	}
	syms := map[string]bool{}
	for _, od := range hold {
		syms[od.Symbol] = true
	}
	log.Warn(fmt.Sprintf("delist exit: %d open orders of %d symbols closed at the last bar price/time (data ended before bar %d)",
		len(hold), len(syms), atMS))
	return nil
}

// gapConfirmDelayMS is how long after last, the end of its last bar, a symbol must stay silent before the hole
// is a data gap / delisting: the time at which the backtest can first know about it. The bars are those the
// calendar expects after last (cal nil = around the clock, the same rule as barGapExceeded).
func gapConfirmDelayMS(cal *calendar.Calendar, last, tfMS int64, gapBars int, minHours float64) int64 {
	return sim.GapConfirmDelayMS(cal, last, tfMS, gapBars, minHours)
}

func (o *SimBroker) delistPenalty() float64 {
	return o.RuntimeCfg.delistPenaltyBps
}

// applyExitPolicy (071) turns the last bar's close into the exit price of a forced data_gap / delist exit:
//   - data_gap (data resumed after the hole): the worse for the position of the last close before the hole and
//     the first open after it (long: lower, short: higher), so a position never dodges the move inside the hole;
//   - delist (data never resumes): the last close moved adversely by bt_delist_penalty_bps.
//
// Slippage is applied afterwards by the caller.
func (o *SimBroker) applyExitPolicy(od *ormo.InOutOrder, req *strat.ExitReq, last float64) float64 {
	switch req.Tag {
	case ExitTagDataGap:
		return sim.GapExitPrice(od.Short, last, req.GapNextOpen)
	case ExitTagDelist:
		return sim.DelistExitPrice(od.Short, last, o.delistPenalty())
	}
	return last
}

// gapFillTime is the booked time of a recovered data_gap exit: min(last bar + confirmation delay, recovery time),
// never before the last bar.
func (o *SimBroker) gapFillTime(od *ormo.InOutOrder, last, nowMS int64, req *strat.ExitReq) int64 {
	gapBars, minHours := o.RuntimeCfg.gapBars, o.RuntimeCfg.gapMinHours
	tfMS := int64(utils.TFToSecs(od.Timeframe)) * 1000
	cal := SessionCalendar(o.instrument(od))
	return sim.GapFillTime(last, nowMS, req.GapRecoverMS, gapConfirmDelayMS(cal, last, tfMS, gapBars, minHours))
}
