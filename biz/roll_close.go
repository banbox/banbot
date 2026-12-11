package biz

import (
	"sort"
	"sync"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// Closing the old leg of a roll in a back-test.
//
// The back-test feeds only the continuous series, so the old contract has no bars of its own in the run. At the
// roll bar T (the first bar of the new contract) the close of the old leg is matched like any exit: the raw bar
// of the OLD contract at T is read from storage (unadjusted, the same rows its own feeder would deliver) and the
// working exit goes through the normal matching (fillPendingOrdersAll -> MatchPendingGuarded): the market exit
// fills at the open of that bar with the engine's slippage, and a bar locked at a price limit, outside a
// session or suspended does not fill it. The exit then stays working and is retried on the old contract's raw bar
// of each following bar of the series, for at most CloseRetries bars after T (config.RollConfig.CloseRetryBars,
// default 5). Fallbacks, both documented behaviours:
//   - the old contract has no bar at T (expired, delisted, not trading): the position is closed at once at the old
//     contract's last known price, as before, with a WARN log;
//   - the retry bound is exhausted: the position is closed at the last known price (a position left on a contract
//     the strategy no longer sees would only be closed later by the expiry guard at the same kind of price, and
//     would carry unmanaged exposure meanwhile), with a WARN log, and the strategy gets EvtOrderRejected
//     (code RejectRollCloseDeferred, Enter=false, Tag = entry tag) so the unrealistic fill is visible.
//
// The auto policy's new leg is held until the old leg is flat (see placeRollEntries): the two legs never overlap.

// RejectRollCloseDeferred is the code of the EvtOrderRejected sent when the old leg of a roll could not be closed
// on the old contract's market within the retry bound and was closed at its last known price.
const RejectRollCloseDeferred = "roll_close_deferred"

// rollCloser is implemented by the order manager that matches the old leg of a roll on the old contract's raw
// bar (the back-test one): rollPositions asks it instead of ExitAndFill.
type rollCloser interface {
	RollClose(ods []*ormo.InOutOrder, req *strat.ExitReq, evt *orm.AdjEvent) *errs.Error
	// RollClosePending tells that the old leg of the continuous instrument sid is not closed yet.
	RollClosePending(sid int32) bool
	// SettleRollCloses matches the working old legs on the old contract's raw bar of the continuous bar.
	SettleRollCloses(bar *orm.DataSeries)
	// BackdateRollEntry stamps a new leg placed at the roll bar as decided at the bar's open.
	BackdateRollEntry(od *ormo.InOutOrder, atMS int64)
}

// RollBarReader returns the stored raw bar of ins with timeframe tf opening at startMS, nil when there is none.
type RollBarReader func(ins *orm.Instrument, tf string, startMS, endMS int64) (*orm.DataSeries, *errs.Error)

type rollClose struct {
	od      *ormo.InOutOrder
	old     *orm.Instrument
	contSid int32
	tries   int
}

type rollCloses struct {
	mu     sync.Mutex
	list   []*rollClose
	reader RollBarReader // nil: the default storage reader
}

func (o *LocalOrderMgr) RollClose(ods []*ormo.InOutOrder, req *strat.ExitReq, evt *orm.AdjEvent) *errs.Error {
	if !o.isBacktest() || evt == nil || evt.PrevSubIns == nil {
		return o.ExitAndFill(ods, req)
	}
	var placed []*ormo.InOutOrder
	for _, od := range ods {
		got, err := o.exitOrder(od, req)
		if err != nil {
			return err
		}
		if got != nil && got.Exit != nil {
			placed = append(placed, got)
		}
	}
	o.rolls.mu.Lock()
	defer o.rolls.mu.Unlock()
	for _, od := range placed {
		// the roll was decided before the roll bar opened: the exit is a market order of the bar's open
		od.Exit.CreateAt, od.Exit.UpdateAt, od.ExitAt = evt.TimeMS, evt.TimeMS, evt.TimeMS
		o.rolls.list = append(o.rolls.list, &rollClose{od: od, old: evt.PrevSubIns, contSid: evt.Sid})
	}
	return nil
}

func (o *LocalOrderMgr) RollClosePending(sid int32) bool {
	o.rolls.mu.Lock()
	defer o.rolls.mu.Unlock()
	for _, rc := range o.rolls.list {
		if rc.contSid == sid {
			return true
		}
	}
	return false
}

func (o *LocalOrderMgr) BackdateRollEntry(od *ormo.InOutOrder, atMS int64) {
	if od == nil || od.Enter == nil || !o.isBacktest() || od.Status != ormo.InOutStatusInit {
		return
	}
	// the new leg is a market order decided from the roll table of the previous day: it fills at the open of the
	// roll bar, not one bar later (the matching skips orders created at or after the bar's close)
	od.Enter.CreateAt, od.Enter.UpdateAt, od.EnterAt = atMS, atMS, atMS
}

func (o *LocalOrderMgr) SettleRollCloses(bar *orm.DataSeries) {
	if bar == nil || bar.IsWarmUp {
		return
	}
	o.rolls.mu.Lock()
	var cur []*rollClose
	for _, rc := range o.rolls.list {
		if rc.contSid == bar.Sid {
			cur = append(cur, rc)
		}
	}
	o.rolls.mu.Unlock()
	if len(cur) == 0 {
		return
	}
	sort.Slice(cur, func(i, j int) bool { return cur[i].od.ID < cur[j].od.ID })
	retries := config.DefaultCloseRetryBars
	if st := o.walletDeps.Strategies; st != nil && bar.Ins != nil {
		retries = st.RollConfigOf(bar.Ins).CloseRetries()
	}
	for _, rc := range cur {
		if done := o.settleRollClose(rc, bar, retries); done {
			o.rolls.mu.Lock()
			for i, it := range o.rolls.list {
				if it == rc {
					o.rolls.list = append(o.rolls.list[:i], o.rolls.list[i+1:]...)
					break
				}
			}
			o.rolls.mu.Unlock()
		}
	}
}

// settleRollClose tries the close of one old leg on the old contract's raw bar of bar; true when the leg is done.
func (o *LocalOrderMgr) settleRollClose(rc *rollClose, bar *orm.DataSeries, retries int) bool {
	od := rc.od
	if od.Status >= ormo.InOutStatusFullExit {
		return true
	}
	if getPendingSub(od) == nil {
		return true
	}
	log := o.Logger()
	raw, err := o.oldContractBar(rc.old, bar)
	if err != nil {
		log.Warn("read the old contract bar at the roll failed", zap.String("sym", rc.old.Symbol), zap.Error(err))
	}
	if raw == nil && err == nil && rc.tries == 0 {
		log.Warn("old contract has no bar at the roll, closing at its last known price",
			zap.String("sym", rc.old.Symbol), zap.Int64("at", bar.TimeMS))
		o.rollFallbackClose(rc, false)
		return true
	}
	if raw != nil {
		if o.effectiveMatchTimeFrame(od, raw) != raw.TimeFrame {
			return false // not a bar this order is matched on (refine timeframe): not a try
		}
		curMap := map[int64]bool{od.ID: true, -od.ID: true}
		if _, mErr := o.fillPendingOrdersAll([]*ormo.InOutOrder{od}, curMap, raw); mErr != nil {
			log.Error("match the old leg close at the roll failed", zap.String("key", od.Key()), zap.Error(mErr))
		}
		if od.Status >= ormo.InOutStatusFullExit {
			return true
		}
	}
	rc.tries++
	if rc.tries > retries {
		log.Warn("old contract close not filled within the retry bound, closing at its last known price",
			zap.String("sym", rc.old.Symbol), zap.Int("bars", retries), zap.String("key", od.Key()))
		o.rollFallbackClose(rc, true)
		return true
	}
	return false
}

// rollFallbackClose closes the old leg at the old contract's last known price, as a fact (T+N locks included).
func (o *LocalOrderMgr) rollFallbackClose(rc *rollClose, notify bool) {
	was := o.forceClose
	o.forceClose = true
	defer func() { o.forceClose = was }()
	if err := o.fillExitNow(rc.od, &strat.ExitReq{Tag: core.ExitTagRoll, Force: true}); err != nil {
		o.Logger().Error("close the old contract at the roll failed", zap.String("key", rc.od.Key()), zap.Error(err))
		return
	}
	if notify {
		o.reportRejection(rc.od, RejectRollCloseDeferred, false)
	}
}

// oldContractBar reads the raw bar of the old contract that opens when the continuous bar does.
func (o *LocalOrderMgr) oldContractBar(old *orm.Instrument, bar *orm.DataSeries) (*orm.DataSeries, *errs.Error) {
	endMS := seriesEndMSForMatch(bar)
	reader := o.rolls.reader
	if reader == nil {
		reader = o.storedRollBar
	}
	row, err := reader(old, bar.TimeFrame, bar.TimeMS, endMS)
	if err != nil || row == nil {
		return nil, err
	}
	out := *row
	out.Sid, out.Ins, out.Adj, out.TimeFrame, out.IsWarmUp = old.ID, old, nil, bar.TimeFrame, false
	if out.EndMS == 0 {
		out.EndMS = endMS
	}
	return &out, nil
}

// storedRollBar reads the unadjusted stored bar of ins from the series storage, like the feeders do.
func (o *LocalOrderMgr) storedRollBar(ins *orm.Instrument, tf string, startMS, endMS int64) (*orm.DataSeries, *errs.Error) {
	deps := o.walletDeps.DataDeps()
	if deps.Storage == nil && (deps.Symbols == nil || deps.Symbols.Storage() == nil) {
		return nil, nil
	}
	sess, conn, err := deps.ConnFor(ins)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	_, rows, err := sess.GetSeries(ins, tf, startMS, endMS, 1, false)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		if row != nil && row.TimeMS == startMS {
			return row, nil
		}
	}
	return nil, nil
}
