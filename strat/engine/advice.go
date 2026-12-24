package engine

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

// AdvicePort decides on new entries of a run. The composition root binds it; strat knows only the answers.
type AdvicePort interface {
	// GateEntry is asked once per new entry of a strategy (see strat.AdviceHost). req is a copy.
	GateEntry(job *strat.StratJob, req *strat.EnterReq, at strat.AdviceEntry) strat.AdviceGate
	// View is the posture applied to a job; ok is false when none is, which includes shadow mode.
	View(job *strat.StratJob) (v strat.AdviceView, ok bool)
}

type advicePortKey struct{}

type advicePortBox struct{ port AdvicePort }

var _ strat.AdviceHost = (*State)(nil)

// SetAdvicePort binds the advice of the run, once and before the first bar; nil means that there is none.
func (s *State) SetAdvicePort(p AdvicePort) { s.SetExt(advicePortKey{}, advicePortBox{p}) }

func (s *State) advicePort() AdvicePort {
	box, _ := s.Ext(advicePortKey{}).(advicePortBox)
	return box.port
}

// AdviceSubject names what a decision about a job is recorded under: the run_policy ID and <market>@<symbol>.
func (s *State) AdviceSubject(job *strat.StratJob) (policy, instrument string) {
	if job.Strat.Policy != nil {
		policy = job.Strat.Policy.ID()
	} else {
		policy = job.Strat.Name
	}
	instrument = job.Ins.Symbol
	if market := s.SymbolCatalog().MarketFor(job.Ins); market != nil {
		instrument = market.Label + config.PairLabelSep + instrument
	}
	return policy, instrument
}

// GateEntry implements strat.AdviceHost: every entry passes when no port is bound.
func (s *State) GateEntry(job *strat.StratJob, req *strat.EnterReq, at strat.AdviceEntry) strat.AdviceGate {
	port := s.advicePort()
	if port == nil {
		return strat.AdviceGate{Act: strat.AdvicePass}
	}
	return port.GateEntry(job, req.Clone(), at)
}

// AdviceView implements strat.AdviceHost.
func (s *State) AdviceView(job *strat.StratJob) (strat.AdviceView, bool) {
	port := s.advicePort()
	if port == nil {
		return strat.AdviceView{}, false
	}
	return port.View(job)
}

// SubmitManualEnter submits an entry a person placed or approved: SubmitEnter without the advice gate.
func (e Job) SubmitManualEnter(req *strat.EnterReq) *errs.Error {
	return e.Eng().SubmitManualEnter(req)
}

// ContinueRoll holds the entry that continues od on the new contract, for the engine's own rolls: what
// JobOrders.RollEntry holds, without the advice gate.
func (e Job) ContinueRoll(od *ormo.InOutOrder, qty, priceRatio float64) {
	var stop, profit float64
	if sl := od.GetStopLoss(); sl != nil {
		stop = sl.Price
	}
	if tp := od.GetTakeProfit(); tp != nil {
		profit = tp.Price
	}
	e.HoldRollEntry(strat.RollEntryRequest(e.Strat.Name, od.ID, od.EnterTag, od.Short, qty, od.Leverage, stop, profit, priceRatio))
}
