package orders

import (
	"sync"

	"github.com/banbox/banbot/execution/ledger"

	accountpkg "github.com/banbox/banbot/biz/account"
	rollspkg "github.com/banbox/banbot/biz/rolls"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// RejectRollCloseDeferred is the code of the EvtOrderRejected sent when the old leg of a back-test roll could not
// be closed on the old contract's market within the retry bound and was closed at its last known price.
const RejectRollCloseDeferred = rule.CodeRollCloseDeferred

// RollBarReader returns the stored raw bar of ins with timeframe tf opening at startMS, nil when there is none.
type RollBarReader func(ins *orm.Instrument, tf string, startMS, endMS int64) (*orm.DataSeries, *errs.Error)

type rollCloses struct {
	Reader RollBarReader // nil: the default storage reader
	once   sync.Once
	book   *rollspkg.RollBook
}

// rollBook is the back-test's state machine; nil outside a back-test (live uses the Hub and shared managers').
func (o *SimBroker) RollBook() *rollspkg.RollBook {
	if !o.IsBacktest() {
		return nil
	}
	o.Rolls.once.Do(func() {
		deps := o.WalletDeps
		env := rollspkg.RollEnv{Deps: deps, Account: o.Account, Mgr: func() accountpkg.IOrderMgr { return o },
			Owns: func(j *strat.StratJob) bool { return j.Account == o.Account }, Clock: o.priceNow}
		o.Rolls.book = rollspkg.NewRollBook(env, &rollspkg.MemRollStore{}, &localRoll{o: o})
	})
	return o.Rolls.book
}

// BackdateRollEntry stamps a new leg placed at the roll bar as decided at the bar's open.
func (o *SimBroker) BackdateRollEntry(od *ormo.InOutOrder, atMS int64) {
	if od == nil || od.Enter == nil || !o.IsBacktest() || od.Status != ormo.InOutStatusInit {
		return
	}
	// the new leg is a market order decided from the roll table of the previous day: it fills at the open of the
	// roll bar, not one bar later (the matching skips orders created at or after the bar's close)
	od.Enter.CreateAt, od.Enter.UpdateAt, od.EnterAt = atMS, atMS, atMS
}

type localRoll struct{ o *SimBroker }

func (x *localRoll) Begin(b *rollspkg.RollBook, job *strat.StratJob, ods []*ormo.InOutOrder, evt *orm.AdjEvent) {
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

func (x *localRoll) Working(*ormo.InOutOrder) bool { return false }

func (x *localRoll) CanOpen(*rollspkg.RollBook, *rollspkg.RollLeg, *strat.StratJob, *orm.DataSeries) (bool, string) {
	return true, ""
}

func (x *localRoll) Opened(_ *rollspkg.RollBook, ents []*ormo.InOutOrder, bar *orm.DataSeries) {
	for _, od := range ents {
		x.o.BackdateRollEntry(od, bar.TimeMS)
	}
}

// try matches the working close of the old leg on the old contract's raw bar of bar.
func (x *localRoll) Try(b *rollspkg.RollBook, leg *rollspkg.RollLeg, od *ormo.InOutOrder, _ *strat.StratJob, bar *orm.DataSeries) rollspkg.RollTry {
	o := x.o
	if od == nil || getPendingSub(od) == nil {
		return rollspkg.RollTry{Kind: rollspkg.TryClosed}
	}
	old := b.OldInstrument(leg)
	if old == nil {
		return rollspkg.RollTry{Kind: rollspkg.TryDeferred, Reason: rollspkg.RollReasonNoMarket}
	}
	log := o.Logger()
	raw, err := o.oldContractBar(old, bar)
	if err != nil {
		log.Warn("read the old contract bar at the roll failed", zap.String("sym", old.Symbol), zap.Error(err))
	}
	if raw == nil && err == nil && leg.Tries == 0 {
		log.Warn("old contract has no bar at the roll, closing at its last known price", zap.String("sym", old.Symbol), zap.Int64("at", bar.TimeMS))
		o.rollFallbackClose(od, false)
		return rollspkg.RollTry{Kind: rollspkg.TryForced, Reason: rollspkg.RollReasonNoMarket}
	}
	if raw == nil {
		return rollspkg.RollTry{Kind: rollspkg.TryDeferred, Reason: rollspkg.RollReasonNoMarket}
	}
	if o.EffectiveMatchTimeFrame(od, raw) != raw.TimeFrame {
		return rollspkg.RollTry{Kind: rollspkg.TrySkip} // not a bar this order is matched on (refine timeframe): not a try
	}
	curMap := OrderIDSet{Ids: []int64{od.ID, -od.ID}}
	if _, mErr := o.fillPendingOrdersAll([]*ormo.InOutOrder{od}, &curMap, raw); mErr != nil {
		log.Error("match the old leg close at the roll failed", zap.String("key", od.Key()), zap.Error(mErr))
	}
	if od.Status >= ormo.InOutStatusFullExit {
		return rollspkg.RollTry{Kind: rollspkg.TryClosed}
	}
	return rollspkg.RollTry{Kind: rollspkg.TryDeferred, Reason: o.rollDeferReason(od, raw)}
}

// rollDeferReason names why the old contract's raw bar could not take the close: the market guard's verdict
// (the same codes as the live pre-check), "unfilled" when the guard allowed the fill.
func (o *SimBroker) rollDeferReason(od *ormo.InOutOrder, raw *orm.DataSeries) string {
	_, li, err := o.LedgerInst(od)
	if err != nil || li == nil {
		return rollspkg.RollReasonUnfilled
	}
	state := marketState(li, raw)
	state.LimitUp, state.LimitDown = ledger.BarBand(li.Inst, raw.Values)
	price, _ := raw.FloatValue("open")
	side := ledger.Sell
	if od.Short {
		side = ledger.Buy
	}
	if verdict, code := li.Inst.GuardFill(side, false, price, state); verdict != ledger.FillAllowed {
		return code
	}
	return rollspkg.RollReasonUnfilled
}

// forceClose closes the exhausted leg at the old contract's last known price.
func (x *localRoll) ForceClose(_ *rollspkg.RollBook, _ *rollspkg.RollLeg, od *ormo.InOutOrder, _ int64) bool {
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
	endMS := SeriesEndMSForMatch(bar)
	reader := o.Rolls.Reader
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
	deps := o.WalletDeps.DataDeps()
	if deps.Storage == nil && (deps.Symbols == nil || deps.Symbols.Storage() == nil) {
		return nil, nil
	}
	sess, conn, err := deps.ConnFor(ins)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	_, rows, err := series.On(sess).GetSeries(deps.Context(), ins, tf, startMS, endMS, 1, false)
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
