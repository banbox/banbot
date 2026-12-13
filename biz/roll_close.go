package biz

import (
	"sync"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// Closing the old leg of a roll in a back-test: the back-test executor of the roll state machine (roll_state.go).
//
// The back-test feeds only the continuous series, so the old contract has no bars of its own in the run. At the
// roll bar T (the first bar of the new contract) the close of the old leg is matched like any exit: the raw bar
// of the OLD contract at T is read from storage (unadjusted, the same rows its own feeder would deliver) and the
// working exit goes through the normal matching (fillPendingOrdersAll -> MatchPendingGuarded): the market exit
// fills at the open of that bar with the engine's slippage, and a bar locked at a price limit, outside a
// session or suspended does not fill it. The exit then stays working and is retried on the old contract's raw bar
// of each following bar of the series, for at most CloseRetries bars after T (config.RollConfig.CloseRetryBars,
// default 5); every failed attempt emits EvtRollClose{deferred} with its cause (the same codes live uses).
// Fallbacks, both documented behaviours:
//   - the old contract has no bar at T (expired, delisted, not trading): the position is closed at once at the old
//     contract's last known price, as before, with a WARN log and EvtRollClose{forced, no_market};
//   - the retry bound is exhausted: the position is closed at the last known price (a position left on a contract
//     the strategy no longer sees would only be closed later by the expiry guard at the same kind of price, and
//     would carry unmanaged exposure meanwhile), with a WARN log, EvtRollClose{forced} and EvtOrderRejected
//     (code RejectRollCloseDeferred, Enter=false, Tag = entry tag) so the unrealistic fill is visible.
//     Live has no such fallback: it holds the position (see roll_state.go).
//
// The auto policy's new leg is released by the state machine once the old leg is flat: the two legs never overlap.

// RejectRollCloseDeferred is the code of the EvtOrderRejected sent when the old leg of a back-test roll could not
// be closed on the old contract's market within the retry bound and was closed at its last known price.
const RejectRollCloseDeferred = "roll_close_deferred"

// RollBarReader returns the stored raw bar of ins with timeframe tf opening at startMS, nil when there is none.
type RollBarReader func(ins *orm.Instrument, tf string, startMS, endMS int64) (*orm.DataSeries, *errs.Error)

type rollCloses struct {
	reader RollBarReader // nil: the default storage reader
	once   sync.Once
	book   *rollBook
}

// rollBook is the back-test's state machine; nil outside a back-test (live uses the Hub and shared managers').
func (o *SimBroker) rollBook() *rollBook {
	if !o.isBacktest() {
		return nil
	}
	o.rolls.once.Do(func() {
		deps := o.walletDeps
		env := rollEnv{deps: deps, account: o.Account, mgr: func() IOrderMgr { return o },
			owns: func(j *strat.StratJob) bool { return j.Account == o.Account }, clock: o.priceNow}
		o.rolls.book = newRollBook(env, &memRollStore{}, &localRoll{o: o})
	})
	return o.rolls.book
}

// BackdateRollEntry stamps a new leg placed at the roll bar as decided at the bar's open.
func (o *SimBroker) BackdateRollEntry(od *ormo.InOutOrder, atMS int64) {
	if od == nil || od.Enter == nil || !o.isBacktest() || od.Status != ormo.InOutStatusInit {
		return
	}
	// the new leg is a market order decided from the roll table of the previous day: it fills at the open of the
	// roll bar, not one bar later (the matching skips orders created at or after the bar's close)
	od.Enter.CreateAt, od.Enter.UpdateAt, od.EnterAt = atMS, atMS, atMS
}

type localRoll struct{ o *SimBroker }

func (x *localRoll) begin(b *rollBook, job *strat.StratJob, ods []*ormo.InOutOrder, evt *orm.AdjEvent) {
	o := x.o
	req := &strat.ExitReq{Tag: core.ExitTagRoll, StratName: job.Strat.Name, Force: true}
	for _, od := range ods {
		got, err := o.exitOrder(od, req)
		if err != nil {
			o.Logger().Error("close the old contract at the roll failed", zap.String("sym", od.Symbol), zap.Error(err))
			continue
		}
		if got != nil && got.Exit != nil {
			// the roll was decided before the roll bar opened: the exit is a market order of the bar's open
			got.Exit.CreateAt, got.Exit.UpdateAt, got.ExitAt = evt.TimeMS, evt.TimeMS, evt.TimeMS
		}
	}
}

func (x *localRoll) working(*ormo.InOutOrder) bool { return false }

func (x *localRoll) canOpen(*rollBook, *rollLeg, *strat.StratJob, *orm.DataSeries) (bool, string) {
	return true, ""
}

func (x *localRoll) opened(_ *rollBook, ents []*ormo.InOutOrder, bar *orm.DataSeries) {
	for _, od := range ents {
		x.o.BackdateRollEntry(od, bar.TimeMS)
	}
}

// try matches the working close of the old leg on the old contract's raw bar of bar.
func (x *localRoll) try(b *rollBook, leg *rollLeg, od *ormo.InOutOrder, _ *strat.StratJob, bar *orm.DataSeries) rollTry {
	o := x.o
	if od == nil || getPendingSub(od) == nil {
		return rollTry{Kind: tryClosed}
	}
	old := b.oldInstrument(leg)
	if old == nil {
		return rollTry{Kind: tryDeferred, Reason: rollReasonNoMarket}
	}
	log := o.Logger()
	raw, err := o.oldContractBar(old, bar)
	if err != nil {
		log.Warn("read the old contract bar at the roll failed", zap.String("sym", old.Symbol), zap.Error(err))
	}
	if raw == nil && err == nil && leg.Tries == 0 {
		log.Warn("old contract has no bar at the roll, closing at its last known price", zap.String("sym", old.Symbol), zap.Int64("at", bar.TimeMS))
		o.rollFallbackClose(od, false)
		return rollTry{Kind: tryForced, Reason: rollReasonNoMarket}
	}
	if raw == nil {
		return rollTry{Kind: tryDeferred, Reason: rollReasonNoMarket}
	}
	if o.effectiveMatchTimeFrame(od, raw) != raw.TimeFrame {
		return rollTry{Kind: trySkip} // not a bar this order is matched on (refine timeframe): not a try
	}
	curMap := orderIDSet{ids: []int64{od.ID, -od.ID}}
	if _, mErr := o.fillPendingOrdersAll([]*ormo.InOutOrder{od}, &curMap, raw); mErr != nil {
		log.Error("match the old leg close at the roll failed", zap.String("key", od.Key()), zap.Error(mErr))
	}
	if od.Status >= ormo.InOutStatusFullExit {
		return rollTry{Kind: tryClosed}
	}
	return rollTry{Kind: tryDeferred, Reason: o.rollDeferReason(od, raw)}
}

// rollDeferReason names why the old contract's raw bar could not take the close: the market guard's verdict
// (the same codes as the live pre-check), "unfilled" when the guard allowed the fill.
func (o *SimBroker) rollDeferReason(od *ormo.InOutOrder, raw *orm.DataSeries) string {
	_, li, err := o.ledgerInst(od)
	if err != nil || li == nil {
		return rollReasonUnfilled
	}
	state := marketState(li, raw)
	state.LimitUp, state.LimitDown = execution.BarLimits(raw.Values)
	price, _ := raw.FloatValue("open")
	side := execution.Sell
	if od.Short {
		side = execution.Buy
	}
	if verdict, code := li.inst.GuardFill(side, false, price, state); verdict != execution.FillAllowed {
		return code
	}
	return rollReasonUnfilled
}

// forceClose closes the exhausted leg at the old contract's last known price.
func (x *localRoll) forceClose(_ *rollBook, _ *rollLeg, od *ormo.InOutOrder, _ int64) bool {
	if od == nil || od.Status >= ormo.InOutStatusFullExit {
		return od != nil
	}
	x.o.Logger().Warn("old contract close not filled within the retry bound, closing at its last known price", zap.String("key", od.Key()))
	x.o.rollFallbackClose(od, true)
	return true
}

// rollFallbackClose closes the old leg at the old contract's last known price, as a fact (T+N locks included).
func (o *SimBroker) rollFallbackClose(od *ormo.InOutOrder, notify bool) {
	was := o.forceClose
	o.forceClose = true
	defer func() { o.forceClose = was }()
	if err := o.fillExitNow(od, &strat.ExitReq{Tag: core.ExitTagRoll, Force: true}); err != nil {
		o.Logger().Error("close the old contract at the roll failed", zap.String("key", od.Key()), zap.Error(err))
		return
	}
	if notify {
		o.reportRejection(od, RejectRollCloseDeferred, false)
	}
}

// oldContractBar reads the raw bar of the old contract that opens when the continuous bar does.
func (o *SimBroker) oldContractBar(old *orm.Instrument, bar *orm.DataSeries) (*orm.DataSeries, *errs.Error) {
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
func (o *SimBroker) storedRollBar(ins *orm.Instrument, tf string, startMS, endMS int64) (*orm.DataSeries, *errs.Error) {
	deps := o.walletDeps.DataDeps()
	if deps.Storage == nil && (deps.Symbols == nil || deps.Symbols.Storage() == nil) {
		return nil, nil
	}
	sess, conn, err := deps.ConnFor(ins)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	_, rows, err := series.On(sess).GetSeries(ins, tf, startMS, endMS, 1, false)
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
