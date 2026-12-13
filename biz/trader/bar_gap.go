package trader

import (
	"fmt"

	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// guardBarGap implements the backtest data-gap guard (config bt_gap_bars). It must run before the new bar's price
// is registered: open orders of the symbol are closed at the last known bar price (the bar before the hole), so
// a position never "earns" the price jump across missing data (e.g. LUNA -> LUNA2 re-listing). Live trading is
// ignored (live has its own lack warning).
func (t *Trader) guardBarGap(cal *calendar.Calendar, timeMS int64, tf, symbol string, prevStopMS, tfMS int64, nextOpen float64) *errs.Error {
	cfg := t.RuntimeDependencies().ConfigView()
	if cfg == nil || cfg.BTGapBars <= 0 || t.liveMode() {
		return nil
	}
	miss, hit := orders.BarGapExceededOn(cal, prevStopMS, timeMS, tfMS, cfg.BTGapBars, cfg.BTGapMinHours)
	if !hit {
		return nil
	}
	closed := 0
	runs := t.accountRuns().runs
	for i := range runs {
		run := &runs[i]
		if !run.trades() {
			continue
		}
		run.openLock.Lock()
		var hold []*ormo.InOutOrder
		for _, od := range orders.ExecutionOpenOrders(run.openOds, t.runtime) {
			if od.Symbol == symbol && od.Status < ormo.InOutStatusFullExit {
				hold = append(hold, od)
			}
		}
		run.openLock.Unlock()
		if len(hold) == 0 {
			continue
		}
		odMgr := run.mgr
		if odMgr == nil {
			return errs.NewMsg(core.ErrRunTime, "order manager is not available for account %s", run.key)
		}
		req := &strat.ExitReq{Tag: orders.ExitTagDataGap, Dirt: core.OdDirtBoth, Force: true, GapNextOpen: nextOpen, GapRecoverMS: timeMS}
		if err := odMgr.ExitAndFill(hold, req); err != nil {
			return err
		}
		closed += len(hold)
	}
	log.Warn(fmt.Sprintf("%s/%s data gap: %d bars (%.1f days) missing before bar %d; closed %d open orders at last price",
		symbol, tf, miss/tfMS, float64(miss)/86400000, timeMS, closed),
		zap.String("symbol", symbol), zap.Int64("gap_ms", miss), zap.Int("closed", closed))
	return nil
}

// sweepDelistedAll runs the in-run delist sweep (066) on every local order manager of the trader.
func (t *Trader) sweepDelistedAll(timeMS int64) *errs.Error {
	cfg := t.RuntimeDependencies().ConfigView()
	if cfg == nil || cfg.BTGapBars <= 0 || t.liveMode() {
		return nil
	}
	runs := t.accountRuns().runs
	for i := range runs {
		if run := &runs[i]; run.trades() && run.bars != nil {
			if err := run.bars.SweepDelisted(timeMS); err != nil {
				return err
			}
		}
	}
	return nil
}
