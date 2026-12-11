package biz

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// rollPositions is the position roll of a continuous futures instrument, shared by every order manager so that
// back-test, dry-run and live behave the same. It runs as an adjustment observer for a roll event
// (orm.AdjEventRoll), after the job's price levels were rescaled and the contract in effect moved to the new
// contract, and before EvtContractRoll and the warm-up replay.
//
// For each job of the account on the continuous instrument, by its roll policy (config.RollPolicyOf):
//   - manual: nothing is done, the strategy gets the event and moves its own positions;
//   - close_only: the job's orders on the old contract are closed (tag core.ExitTagRoll). Back-test: the exit is
//     matched like any exit on the old contract's raw bar of the roll bar, may be deferred by a limit lock or a
//     suspension and falls back to the last price (roll_close.go); live and dry-run: ExitAndFill;
//   - auto (default): the same, then the same position (direction, quantity, entry tag, converted stop-loss and
//     take-profit) is requested on the new contract. The request goes through the normal admission (lot size,
//     minimum quantity, price limits, funds): a refusal reaches the strategy as EvtOrderRejected carrying the
//     entry tag, the old leg stays closed and the account is flat in this instrument.
//
// The new leg is placed by placeRollEntries when the first bar of the new contract has priced it and the old
// leg is flat. Back-test exposure: both legs trade at the open of the roll bar T (old contract's raw bar, new
// contract's raw bar), zero flat bars and zero overlap; a deferred old close delays the new leg to the same bar
// the old leg fills on. The old leg is always closed first, so a failure of the new leg never leaves both legs
// open. Orders not yet filled on the old contract are cancelled and not re-placed.
func rollPositions(strategies *strat.State, ours func(*strat.StratJob) bool, mgr IOrderMgr, evt *orm.AdjEvent, log *zap.Logger) {
	if strategies == nil || mgr == nil || evt == nil || evt.Kind != orm.AdjEventRoll || evt.Warmup || evt.PrevSubIns == nil {
		return
	}
	for _, job := range strategies.CollectJobs() {
		if job == nil || job.Ins == nil || job.Ins.ID != evt.Sid || !ours(job) {
			continue
		}
		policy := job.RollPolicy()
		if policy == config.RollPolicyManual {
			continue
		}
		old := job.OrdersOn(evt.PrevSubIns.Symbol)
		if len(old) == 0 {
			continue
		}
		type leg struct {
			od  *ormo.InOutOrder
			qty float64
		}
		var legs []leg
		for _, od := range old {
			if qty := od.HoldAmount(); qty > 0 {
				legs = append(legs, leg{od, qty})
			}
		}
		req := &strat.ExitReq{Tag: core.ExitTagRoll, StratName: job.Strat.Name, Force: true}
		var err *errs.Error
		if rc, ok := mgr.(rollCloser); ok {
			err = rc.RollClose(old, req, evt)
		} else {
			err = mgr.ExitAndFill(old, req)
		}
		if err != nil {
			log.Error("close the old contract at the roll failed", zap.String("sym", evt.PrevSubIns.Symbol), zap.Error(err))
			continue
		}
		if policy != config.RollPolicyAuto {
			continue
		}
		for _, l := range legs {
			if err := job.RollEntry(l.od, l.qty, evt.PriceRatio); err != nil {
				log.Warn("open the new contract at the roll failed", zap.String("sym", job.Ins.Symbol), zap.Error(err))
			}
		}
	}
}

func rejectRoll(log *zap.Logger, job *strat.StratJob, err *errs.Error) {
	log.Warn("roll entry rejected", zap.String("sym", job.Ins.Symbol), zap.Error(err))
}

// placeRollEntries places the entries held by rollPositions once bar, the first bar of a contract after a roll,
// has priced the new contract. Entries wait while the old leg of the job is still working (a deferred close).
// Back-test: an entry is stamped as decided at the open of bar (barMS) so that the matching of that same bar
// fills it at the new contract's open, together with the old leg: the one-bar gap of an order created after the
// bar closed does not apply to a roll leg.
func placeRollEntries(strategies *strat.State, mgrOf func(account string) IOrderMgr, sid int32, barMS int64, log *zap.Logger) {
	for _, job := range strategies.CollectJobs() {
		if job == nil || job.Ins == nil || job.Ins.ID != sid {
			continue
		}
		mgr := mgrOf(job.Account)
		if mgr == nil {
			continue
		}
		rc, isRc := mgr.(rollCloser)
		if isRc && rc.RollClosePending(sid) {
			continue
		}
		if !job.TakeRollEntries() {
			continue
		}
		ents, _, err := mgr.ProcessOrders(job)
		if isRc {
			for _, od := range ents {
				rc.BackdateRollEntry(od, barMS)
			}
		}
		if err != nil {
			rejectRoll(log, job, err)
		}
	}
}
