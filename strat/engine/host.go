package engine

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/derive"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	ta "github.com/banbox/banta"
)

// State is the strat.Host of its jobs: the strategy SDK reaches the runtime's registries and account views only
// through this port.
var _ strat.Host = (*State)(nil)

// AccountBook implements Host.
func (s *State) AccountBook() *rtenv.AccountBook { return s.runtimeAccounts }

// CoreState implements Host.
func (s *State) CoreState() *core.State { return s.Core }

// DefaultAccount implements Host: the account of the bound metrics reader / order processor, else the runtime's
// default account.
func (s *State) DefaultAccount() string {
	s.runtimeBindMu.Lock()
	acc := s.accountMetricsAccount
	if acc == "" {
		acc = s.orderProcessorAccount
	}
	s.runtimeBindMu.Unlock()
	if acc != "" {
		return acc
	}
	return runtimeDefaultAccountFor(s)
}

// AccountMetrics implements Host.
func (s *State) AccountMetrics(account string) strat.AccountMetrics {
	s.runtimeBindMu.Lock()
	reader := s.accountMetrics
	s.runtimeBindMu.Unlock()
	if reader == nil {
		return strat.AccountMetrics{}
	}
	return reader(account)
}

// ObserveEquity implements Host.
func (s *State) ObserveEquity(account string, equity float64) float64 {
	return s.ObserveAccountEquity(account, equity)
}

// PeakEquity implements Host.
func (s *State) PeakEquity(account string) float64 { return s.AccountPeakEquity(account) }

// AccountBridge implements Host.
func (s *State) AccountBridge() strat.AccountBridge { return s.accountBridge() }

// AddFailOpen implements Host.
func (s *State) AddFailOpen(account, tag string) { s.AddAccFailOpen(account, tag) }

// CountReject implements Host.
func (s *State) CountReject(symbol, reason string) { s.rejects.add(symbol, reason) }

// CountFunnel implements strat.FunnelHost.
func (s *State) CountFunnel(kind strat.FunnelKind) {
	if kind < strat.FunnelKinds {
		s.funnel[kind].Add(1)
	}
}

// EntryFunnel returns the entry-funnel counters summed over every job of the run (a pure diagnostic).
func (s *State) EntryFunnel() strat.EntryFunnel {
	if s == nil {
		return strat.EntryFunnel{}
	}
	var c [strat.FunnelKinds]int64
	for i := range c {
		c[i] = s.funnel[i].Load()
	}
	return strat.FunnelFromCounts(c)
}

// ObservesRequests implements Host.
func (s *State) ObservesRequests() bool { return s.orderRequestObserver != nil }

// ObserveRequest implements Host.
func (s *State) ObserveRequest(job *strat.StratJob, entry *strat.EnterReq, exit *strat.ExitReq, orders []*ormo.InOutOrder, rejection string) {
	if s.orderRequestObserver != nil {
		s.orderRequestObserver(job, job.NowMS(), entry, exit, orders, rejection)
	}
}

// Exchange implements Host.
func (s *State) Exchange(ins *orm.Instrument) banexg.Venue { return s.exchangeOf(ins) }

// TmpEnv implements Host.
func (s *State) TmpEnv(key strat.EnvKey, fresh func() *ta.BarEnv) *ta.BarEnv {
	s.ensureMaps()
	s.tmpEnvLock.Lock()
	defer s.tmpEnvLock.Unlock()
	e := s.tmpEnvs[key]
	if e == nil {
		e = fresh()
		s.tmpEnvs[key] = e
	}
	return e
}

// SetTmpEnv implements Host.
func (s *State) SetTmpEnv(key strat.EnvKey, env *ta.BarEnv) {
	s.tmpEnvLock.Lock()
	s.tmpEnvs[key] = env
	s.tmpEnvLock.Unlock()
}

// InlineDerived implements Host.
func (s *State) InlineDerived(key string, spec *derive.Spec) *strat.DataSub {
	return s.inlineDerived.Subscription(key, spec)
}

// FinStore implements Host.
func (s *State) FinStore() *strat.FinStore { return &s.fin }

// FinRunEndMS implements Host: the last time a back-test asks about (0 = unknown or live: no upper bound).
func (s *State) FinRunEndMS() int64 {
	if s == nil || s.Core == nil || !s.Core.IsBacktest() || s.ConfigView() == nil || s.ConfigView().TimeRange == nil {
		return 0
	}
	return s.ConfigView().TimeRange.EndMS
}

// BondLoader implements Host.
func (s *State) BondLoader() func(ins *orm.Instrument) (strat.BondFacts, bool, error) {
	if load := s.bondLoad.Load(); load != nil {
		return *load
	}
	return nil
}
