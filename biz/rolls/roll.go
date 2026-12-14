package rolls

import (
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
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
//   - close_only: the job's orders on the old contract are closed (tag core.ExitTagRoll) by the roll state
//     machine (roll_state.go): one attempt per bar, deferred by a limit lock, a suspension or a closed session,
//     bounded by close_retry_bars; back-test: matched on the old contract's raw bar, last price as the fallback
//     (roll_close.go); live and dry-run: pre-checked and sent (roll_live.go), the position is held on exhaustion;
//   - auto (default): the same, then the same position (direction, quantity, entry tag, converted stop-loss and
//     take-profit) is requested on the new contract. The request goes through the normal admission (lot size,
//     minimum quantity, price limits, funds): a refusal reaches the strategy as EvtOrderRejected carrying the
//     entry tag, the old leg stays closed and the account is flat in this instrument.
//
// The new leg is released by the state machine when the old leg is flat. Back-test exposure: both legs trade at
// the open of the roll bar T (old contract's raw bar, new contract's raw bar), zero flat bars and zero overlap; a
// deferred old close delays the new leg to the same bar the old leg fills on. Live: the close is sent on the bar
// that carried the roll, confirmed within it, and the entry is sent right after in the same bar when the new
// contract's session is open (the exposure gap is the venue's confirmation latency). The old leg is always closed
// first, so a failure of the new leg never leaves both legs open. Orders not yet filled on the old contract are
// cancelled and not re-placed.
//
// A manager without a state machine (a minimal IOrderMgr) gets the direct path: ExitAndFill, the entry held for
// placeRollEntries.
func RollPositions(strategies *engine.State, ours func(*strat.StratJob) bool, mgr accountpkg.IOrderMgr, evt *orm.AdjEvent, log *zap.Logger) {
	if strategies == nil || mgr == nil || evt == nil || evt.Kind != orm.AdjEventRoll || evt.Warmup || evt.PrevSubIns == nil {
		return
	}
	if p, ok := mgr.(freshJobPublisher); ok {
		// the decision reads the jobs' orders exactly once, on the roll bar: a fill the account acknowledged but
		// the jobs were not yet told of would stay on the old contract until its expiry
		p.PublishFreshJobs()
	}
	for _, job := range strategies.CollectJobs() {
		if job == nil || job.Ins == nil || job.Ins.ID != evt.Sid || !ours(job) {
			continue
		}
		policy := job.Facts().RollPolicy()
		if policy == config.RollPolicyManual {
			continue
		}
		old := job.Orders().On(evt.PrevSubIns.Symbol)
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
		if book := RollBookOf(mgr); book != nil {
			var held []*ormo.InOutOrder
			for _, l := range legs {
				held = append(held, l.od)
			}
			if fresh := book.Open(job, held, evt, policy != config.RollPolicyAuto); len(fresh) > 0 {
				book.Exec.Begin(book, job, fresh, evt)
			}
			continue
		}
		req := &strat.ExitReq{Tag: core.ExitTagRoll, StratName: job.Strat.Name, Force: true}
		err := mgr.ExitAndFill(old, req)
		if err != nil {
			log.Error("close the old contract at the roll failed", zap.String("sym", evt.PrevSubIns.Symbol), zap.Error(err))
			continue
		}
		if policy != config.RollPolicyAuto {
			continue
		}
		for _, l := range legs {
			if err := job.Orders().RollEntry(l.od, l.qty, evt.PriceRatio); err != nil {
				log.Warn("open the new contract at the roll failed", zap.String("sym", job.Ins.Symbol), zap.Error(err))
			}
		}
	}
}

// rollBookOf is the roll state machine of a manager, nil for a manager that has none.
func RollBookOf(mgr accountpkg.IOrderMgr) *RollBook {
	if h, ok := mgr.(interface{ RollBook() *RollBook }); ok {
		return h.RollBook()
	}
	return nil
}

func rejectRoll(log *zap.Logger, job *strat.StratJob, err *errs.Error) {
	log.Warn("roll entry rejected", zap.String("sym", job.Ins.Symbol), zap.Error(err))
}

// placeRollEntries places the entries held for managers without a roll state machine once bar, the first bar of
// a contract after a roll, has priced the new contract. (Managers with one release their entries themselves.)
func PlaceRollEntries(strategies *engine.State, mgrOf func(account string) accountpkg.IOrderMgr, sid int32, log *zap.Logger) {
	for _, job := range strategies.CollectJobs() {
		if job == nil || job.Ins == nil || job.Ins.ID != sid {
			continue
		}
		mgr := mgrOf(job.Account)
		if mgr == nil || RollBookOf(mgr) != nil {
			continue
		}
		if !engine.Of(job).TakeRollEntries() {
			continue
		}
		if _, _, err := mgr.ProcessOrders(job); err != nil {
			rejectRoll(log, job, err)
		}
	}
}
