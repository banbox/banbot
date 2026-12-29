package engine

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
)

// ProposalDropObserver is an optional extension of ProposalPort, told why an answer was not entered. It is called on
// the trading goroutine under the rules of AdvicePort.
type ProposalDropObserver interface {
	DropProposal(ticket, reason string)
}

// ProposalQuestion is an entry a strategy asks for. Every figure was read on the trading goroutine from the job's
// closed bars and the account; nothing in it can place or change an order.
type ProposalQuestion struct {
	AdviceSubject
	strat.ProposalAsk
	// Account figures, all zero when the equity is not known.
	EquityKnown                 bool
	Equity, Available, Drawdown float64 // Drawdown is the share of the equity lost since its peak
	Currency                    string
	MayOpenLong, MayOpenShort   bool
}

// ProposalPort is an optional extension of AdvicePort that answers AI-proposed entries. It follows the rules of
// AdvicePort: memory only, on the trading goroutine.
type ProposalPort interface {
	// AskProposal takes a question. An empty ticket is a refusal with its reason code; a ticket means that exactly
	// one TakeProposal follows.
	AskProposal(q ProposalQuestion) (ticket, reason string)
	// TakeProposal is the answer of a ticket; ready false means that none arrived in time, and the question is dropped.
	TakeProposal(ticket string) (answer strat.ProposalAnswer, ready bool)
	// ResolveProposal validates the answer of a ticket again, against the price now.
	ResolveProposal(ticket string, refPrice float64) strat.ProposalAnswer
}

var _ strat.ProposalHost = (*State)(nil)

// proposals is the port of a run that answers proposals for the job, or the reason why there is none.
func (s *State) proposals(job *strat.StratJob) (*adviceBinding, ProposalPort, string) {
	cfg := s.ConfigView()
	b := s.advice()
	if cfg == nil || cfg.AIAdvice == nil || !cfg.AIAdvice.Propose.Enabled || s.Core == nil || s.Core.IsReal() || b == nil {
		return nil, nil, strat.ProposalDisabled
	}
	port, ok := b.port.(ProposalPort)
	if !ok {
		return nil, nil, strat.ProposalDisabled
	}
	policy := job.Strat.Name
	if job.Strat.Policy != nil {
		policy = job.Strat.Policy.ID()
	}
	if !cfg.AIAdvice.AppliesTo(policy) {
		return nil, nil, strat.ProposalNotCovered
	}
	return b, port, ""
}

// CheckProposal implements strat.ProposalHost.
func (s *State) CheckProposal(job *strat.StratJob) string {
	_, _, reason := s.proposals(job)
	return reason
}

// AskProposal implements strat.ProposalHost.
func (s *State) AskProposal(job *strat.StratJob, ask strat.ProposalAsk) (ticket, reason string) {
	b, port, reason := s.proposals(job)
	if reason != "" {
		return "", reason
	}
	sub := s.adviceSubject(job)
	if sub.DecisionTF != "" {
		return "", strat.ProposalWrongPhase
	}
	if until, _ := s.Core.NoEnterUntilFor(job.Account); until > sub.NowMS || s.Core.IsPairBanned(job.Ins.ID, sub.NowMS) {
		return "", strat.ProposalPaused
	}
	q := ProposalQuestion{AdviceSubject: sub, ProposalAsk: ask,
		MayOpenLong: job.Orders().CanOpen(false), MayOpenShort: job.Orders().CanOpen(true)}
	if m := s.AccountMetrics(job.Account); m.Valid && m.Equity > 0 {
		q.EquityKnown, q.Equity, q.Available = true, m.Equity, m.Available
		if peak := max(m.Peak, s.AccountPeakEquity(job.Account), m.Equity); peak > 0 {
			q.Drawdown = 1 - m.Equity/peak
		}
		q.Currency = s.ConfigView().BaseCurrency
	}
	reason = strat.ProposalError
	s.askAdvice(b, func() { ticket, reason = port.AskProposal(q) })
	return ticket, reason
}

// TakeProposal implements strat.ProposalHost. A shadow run records proposals and acts on none.
func (s *State) TakeProposal(job *strat.StratJob, ticket string) (answer strat.ProposalAnswer, ready bool) {
	b, port, reason := s.proposals(job)
	if reason != "" {
		return strat.ProposalAnswer{Reason: reason}, true
	}
	answer, ready = strat.ProposalAnswer{Reason: strat.ProposalError}, true
	s.askAdvice(b, func() { answer, ready = port.TakeProposal(ticket) })
	if b.mode == config.AdviceShadow {
		answer, ready = strat.ProposalAnswer{RecordID: answer.RecordID, Reason: strat.ProposalShadow}, true
	}
	return answer, ready
}

// ResolveProposal implements strat.ProposalHost.
func (s *State) ResolveProposal(job *strat.StratJob, ticket string, refPrice float64) strat.ProposalAnswer {
	b, port, reason := s.proposals(job)
	if reason == "" && b.mode == config.AdviceShadow {
		reason = strat.ProposalShadow
	}
	if reason != "" {
		return strat.ProposalAnswer{Reason: reason}
	}
	answer := strat.ProposalAnswer{Reason: strat.ProposalError}
	s.askAdvice(b, func() { answer = port.ResolveProposal(ticket, refPrice) })
	return answer
}

// DropProposal implements strat.ProposalHost.
func (s *State) DropProposal(job *strat.StratJob, ticket, reason string) {
	b, port, refused := s.proposals(job)
	if refused != "" {
		return
	}
	if observer, ok := port.(ProposalDropObserver); ok {
		s.askAdvice(b, func() { observer.DropProposal(ticket, reason) })
	}
}
