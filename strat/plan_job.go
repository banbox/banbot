package strat

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
	ta "github.com/banbox/banta"
)

// PlanJob is a job built only to plan a strategy: the startup callbacks (OnStartUp, OnPairInfos, OnDataSubs) run
// against it to declare their subscriptions, warmup and timeframes. It has no data and no fundamentals, cannot
// place orders (every order API is refused and recorded) and never reaches an event path, so StratJob carries no
// planning state of its own.
type PlanJob struct {
	// Job is the view handed to strategy callbacks; its runtime context points back at the PlanJob.
	Job     *StratJob
	effects []string
}

// NewPlanJob creates the planning job of one strategy, symbol and timeframe.
func NewPlanJob(strategy *TradeStrat, env *ta.BarEnv, symbol *orm.Instrument, tf, account string) *PlanJob {
	p := &PlanJob{Job: NewJob(strategy, env, symbol, tf, account)}
	// a plan has no data: its hub is never configured by an event and its fundamentals views are fixed to "none"
	p.Job.fin = finNone
	p.Job.setRuntime(Runtime{Plan: p})
	return p
}

// Effects returns the order APIs the callbacks invoked, in call order.
func (p *PlanJob) Effects() []string {
	if p == nil {
		return nil
	}
	return p.effects
}

// refuseOrder records an order API call and returns the refusal the strategy sees.
func (p *PlanJob) refuseOrder(name string) *errs.Error {
	p.effects = append(p.effects, name)
	return errs.NewMsg(core.ErrRunTime, "%s is forbidden during strategy inspection", name)
}

// planning reports whether the job belongs to a PlanJob.
func (s *StratJob) planning() bool { return s.rt != nil && s.rt.Plan != nil }

// refusedByPlan is the order-API gate: it returns the refusal when the job is a planning job, nil otherwise.
func (s *StratJob) refusedByPlan(name string) *errs.Error {
	if s.rt == nil || s.rt.Plan == nil {
		return nil
	}
	return s.rt.Plan.refuseOrder(name)
}
