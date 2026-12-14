package rolls

import (
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"go.uber.org/zap"
)

// rollIntentStore is implemented by order managers that persist the entry leg of a roll.
type rollIntentStore interface {
	PendingRollEntries(job *strat.StratJob, state *engine.State) []*strat.EnterReq
}

// freshJobPublisher is implemented by managers whose jobs see the orders through a projection that can lag the
// account's committed state: PublishFreshJobs applies everything committed, then publishes.
type freshJobPublisher interface {
	PublishFreshJobs()
}

// jobPublisher is implemented by order managers that hand the open orders to the strategy jobs themselves.
type jobPublisher interface {
	PublishJobs()
}

// reconcileRolls repairs the rolls of the continuous series sid that a restart interrupted, see above. Live only.
func ReconcileRolls(strategies *engine.State, mgrOf func(account string) accountpkg.IOrderMgr, sid int32, log *zap.Logger) {
	if strategies == nil {
		return
	}
	for _, job := range strategies.CollectJobs() {
		if job == nil || job.Ins == nil || job.Ins.ID != sid || !job.Facts().Continuous() {
			continue
		}
		mapped := job.Facts().Mapped()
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
		for _, sym := range job.Facts().ContractSymbols() {
			if sym == mapped.Symbol || done[sym] || len(job.Orders().On(sym)) == 0 {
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
			RollPositions(strategies, func(j *strat.StratJob) bool { return j == job }, mgr, evt, log)
		}
	}
}
