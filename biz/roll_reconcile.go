package biz

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"go.uber.org/zap"
)

// Restart safety of a contract roll in live and dry-run. The data layer delivers a roll as an event only to a
// process that sees the roll bar; a process that starts after the effective time sees no event (the warm-up
// absorbs it), so the first live bar of each continuous series reconstructs it from state:
//
//   - an order still open on a contract other than the one in effect had its roll decided but not carried out
//     (restart between the decision and the exit, or after a deferred close): the same roll handler runs with an
//     event rebuilt from the roll table (engine.State.RollPath), exactly as the live event would have;
//   - a manager with a roll state machine (roll_state.go) resumes its persisted records by itself on the first
//     bar: the leg state says whether the close or the entry is still due. A manager without one holds the entry
//     leg it recorded and never placed (see HubOrderMgr.PendingRollEntries) again.
//
// Both are idempotent: a roll that already ran leaves no open order on the old contract, the exit and entry
// commands carry identities derived from the old leg (strat.RollExitCommandID / RollEntryCommandID), and the held
// entries are de-duplicated by that identity. A restart before the effective time has nothing to reconcile.

// rollIntentStore is implemented by order managers that persist the entry leg of a roll.
type rollIntentStore interface {
	PendingRollEntries(job *strat.StratJob, state *engine.State) []*strat.EnterReq
}

// jobPublisher is implemented by order managers that hand the open orders to the strategy jobs themselves.
type jobPublisher interface {
	PublishJobs()
}

// reconcileRolls repairs the rolls of the continuous series sid that a restart interrupted, see above. Live only.
func reconcileRolls(strategies *engine.State, mgrOf func(account string) IOrderMgr, sid int32, log *zap.Logger) {
	if strategies == nil {
		return
	}
	for _, job := range strategies.CollectJobs() {
		if job == nil || job.Ins == nil || job.Ins.ID != sid || !job.Continuous() {
			continue
		}
		mapped := job.Mapped()
		mgr := mgrOf(job.Account)
		if mapped == nil || mgr == nil {
			continue
		}
		if p, ok := mgr.(jobPublisher); ok {
			// the orders restored at startup must be on the job before the first live bar looks for them
			p.PublishJobs()
		}
		if store, ok := mgr.(rollIntentStore); ok {
			for _, req := range store.PendingRollEntries(job, strategies) {
				log.Warn("resuming a roll entry interrupted by a restart", zap.String("pair", job.Ins.Symbol), zap.String("command", req.CommandID))
				engine.Of(job).HoldRollEntry(req)
			}
		}
		done := map[string]bool{}
		for _, sym := range job.ContractSymbols() {
			if sym == mapped.Symbol || done[sym] || len(job.OrdersOn(sym)) == 0 {
				continue
			}
			done[sym] = true
			prev, err := strategies.Symbols.Resolve(sym)
			if err != nil || prev == nil {
				continue
			}
			_, ratio, ok := strategies.RollPath(sid, prev)
			if !ok {
				ratio = 1
				log.Warn("roll path unknown, the protective levels of the rolled entry are not converted", zap.String("pair", job.Ins.Symbol), zap.String("from", sym))
			}
			log.Warn("closing a position left on an old contract by an interrupted roll",
				zap.String("pair", job.Ins.Symbol), zap.String("from", sym), zap.String("to", mapped.Symbol))
			evt := &orm.AdjEvent{Kind: orm.AdjEventRoll, Sid: sid, PrevSubIns: prev, SubIns: mapped, PriceRatio: ratio, LevelRatio: 1}
			rollPositions(strategies, func(j *strat.StratJob) bool { return j == job }, mgr, evt, log)
		}
	}
}
