package runner

import (
	"context"
	"slices"

	fcore "github.com/banbox/banbot/factor/core"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	fstore "github.com/banbox/banbot/factor/store"
)

func (l *Live) proposePolicyRound(ctx context.Context, frame fcore.Frame, universe fcore.Universe, pl roundPlan, completed, decision int64, token fcore.RoundToken, diagnostics []fportfolio.Diagnostic) error {
	sp := l.k.spec(frame, universe, pl)
	sequence, evidence := pl.sequence, pl.evidence
	l.mu.Lock()
	quotes := copyQuotes(l.quotes)
	rowsCopy := make(map[fcore.StreamKey]fstore.VersionRecord, len(l.rows))
	for k, v := range l.rows {
		rowsCopy[k] = v
	}
	l.mu.Unlock()
	l.policy.observeLiveRows(l.c, l.engine.plan, rowsCopy, quotes, decision, completed)
	pending, err := l.policy.propose(ctx, l.c, frame, universe, pl.ideal, sp, decision, evidence, quotes, false)
	if err != nil {
		return err
	}
	diagnostics = append(diagnostics, pl.diags...)
	diagnostics = append(diagnostics, pending.proposal.Reasons...)
	if l.clock() >= sp.ExpireAt {
		return fcore.ErrRoundExpired
	}
	if err = emitAllocationDecision(l.out, frame, pending.proposal.Target, diagnostics); err != nil {
		return err
	}
	if _, err = l.barrier.Context(token); err != nil {
		return err
	}
	l.mu.Lock()
	if l.stopped || l.generation != token.Generation {
		l.mu.Unlock()
		return fcore.ErrRoundStale
	}
	if l.clock() >= sp.ExpireAt {
		l.mu.Unlock()
		return fcore.ErrRoundExpired
	}
	l.sequence = sequence
	l.lastDecision = decision
	l.dashboardBuilderBusy = false
	l.policyPending = pending
	if pending.noop {
		l.policyPending = nil
	}
	l.updatePolicyScope(evidence, pending)
	l.mu.Unlock()
	return l.process(ctx)
}

func (l *Live) updatePolicyScope(evidence fportfolio.PortfolioEvidence, pending *pendingProposal) {
	seen := map[int32]bool{}
	for sid, position := range evidence.Positions {
		if position.Quantity != "0" && position.Quantity != "" || position.PendingQuantity != "0" && position.PendingQuantity != "" || position.PendingUnknown {
			seen[sid] = true
		}
	}
	if pending != nil && pending.proposal.Target != nil {
		for sid, a := range pending.proposal.Target.Allocations() {
			if a.Value != "0" {
				seen[sid] = true
			}
		}
	}
	ids := make([]int32, 0, len(seen))
	for sid := range seen {
		ids = append(ids, sid)
	}
	slices.Sort(ids)
	l.policyScope.Store(&ids)
}

func (l *Live) monitorPolicy(ctx context.Context, universe fcore.Universe, decision int64, token fcore.RoundToken) error {
	now := l.clock()
	if now >= decision+l.c.ExpiryMS {
		return fcore.ErrRoundExpired
	}
	l.mu.Lock()
	sequence := l.sequence
	quotes := copyQuotes(l.quotes)
	l.mu.Unlock()
	pending, evidence, next, err := l.k.monitor(ctx, universe, decision, now, decision+l.c.ExpiryMS, sequence, quotes)
	if err != nil {
		return err
	}
	if _, err = l.barrier.Context(token); err != nil {
		return err
	}
	l.mu.Lock()
	if l.stopped || l.generation != token.Generation {
		l.mu.Unlock()
		return fcore.ErrRoundStale
	}
	l.sequence = next
	if !pending.noop {
		l.policyPending = pending
	}
	l.updatePolicyScope(evidence, pending)
	l.mu.Unlock()
	return l.process(ctx)
}

// settlePolicy is the live counterpart of replayRun.settlePolicy.
func (l *Live) settlePolicy(ctx context.Context, now int64) error {
	l.mu.Lock()
	if l.stopped {
		l.mu.Unlock()
		return fcore.ErrRoundStale
	}
	pending := l.policyPending
	if pending == nil {
		l.mu.Unlock()
		return nil
	}
	if now >= pending.spec.ExpireAt {
		l.policyPending = nil
		l.mu.Unlock()
		return nil
	}
	quotes := copyQuotes(l.quotes)
	l.mu.Unlock()
	refreshed, refreshErr := l.policy.refresh(ctx, l.c, pending, l.sink, nil, quotes, now)
	if refreshErr != nil {
		return refreshErr
	}
	l.mu.Lock()
	if l.stopped || l.policyPending != pending {
		l.mu.Unlock()
		return fcore.ErrRoundStale
	}
	l.policyPending = refreshed
	pending = refreshed
	declared := l.ExecutionSIDs()
	previous := l.policy.previous
	l.mu.Unlock()
	ready, err := proposalReady(ctx, l.sink, pending, previous, quotes, now, declared)
	if err != nil || !ready {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	receipt, err := l.k.acceptProposal(ctx, pending, quotes, now)
	if receipt.Accepted {
		l.mu.Lock()
		if acceptErr := l.policy.accepted(pending); acceptErr != nil {
			l.mu.Unlock()
			return acceptErr
		}
		if l.policyPending == pending {
			l.policyPending = nil
		}
		stopped := l.stopped
		l.mu.Unlock()
		if stopped {
			return fcore.ErrRoundStale
		}
		if outputErr := l.k.proposalAccepted(ctx, pending.proposal.Target, now); outputErr != nil {
			return outputErr
		}
	}
	return receiptError(receipt, err)
}
