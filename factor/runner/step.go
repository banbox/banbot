package runner

import (
	"context"
	"errors"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/factor/backtest"
	fcore "github.com/banbox/banbot/factor/core"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
)

// roundStep is the round-step kernel shared by replay (Run) and Live. It holds
// the operations of one round that do not depend on where the round came from:
// execution readiness and commit of a pending target, admission and reporting
// of a policy proposal, and the plan (evidence, sequence, ideal portfolio) of a
// decision. Both drivers own the state those operations act on:
//
//   - replay (replayRun) is "archive input source + loop": single goroutine, no
//     locks, optional in-memory Book, round time is the batch time;
//   - Live is "push source + barrier": records arrive through Observe, rounds are
//     flushed by the provider, state transitions run under Live.mu and every
//     step re-checks the real clock (expiry), staleness (Stop/generation) and
//     the barrier.
//
// Those differences stay in the drivers. The kernel only encodes the two
// differences that reach into a step, through live: quotes handed to the kernel
// are already a caller-owned snapshot (replay copies before giving them to the
// sink), and an output state must come from a reconciled StateSource (replay
// falls back to the in-memory Book).
type roundStep struct {
	c      *Config
	sink   Sink
	out    Output
	engine *decisionEngine
	policy *policyRun
	book   *backtest.Book // replay Weights mode only
	live   bool
}

// targetsReady resolves the effective targets of an executable pending target
// and reports whether every instrument to trade has an execution quote observed
// at or after ExecutableAt (terminal/option settled instruments are exempt).
func (k *roundStep) targetsReady(ctx context.Context, p, previous *fportfolio.TargetPortfolio, quotes map[int32]backtest.Quote, now int64) (effective map[int32]float64, ready bool, err error) {
	sp := p.Spec()
	effective, err = p.EffectiveTargets(previous)
	if err != nil {
		return nil, false, err
	}
	required := effective
	if sp.Mode == fportfolio.Patch {
		required = p.Targets()
	}
	ready = true
	for sid := range required {
		settled, err := terminalQuoteExempt(ctx, k.sink, k.book, sid, required[sid] == 0)
		if !settled && err == nil {
			settled, err = optionQuoteExempt(ctx, k.sink, sid, required[sid] == 0, now)
		}
		if err != nil {
			return nil, false, err
		}
		if settled {
			continue
		}
		q, ok := quotes[sid]
		if !ok || q.AtMS < sp.ExecutableAt || q.AvailableAt > now {
			ready = false
		}
	}
	return effective, ready, nil
}

// commitTargets hands a ready pending target to the account sink (and the
// in-memory Book in Weights mode) and returns it as the new executed portfolio.
func (k *roundStep) commitTargets(ctx context.Context, p *fportfolio.TargetPortfolio, effective map[int32]float64, quotes map[int32]backtest.Quote, now int64) (*fportfolio.TargetPortfolio, error) {
	if k.sink != nil {
		if err := k.sink.ProcessSnapshot(ctx, p, k.sinkQuotes(quotes), now); err != nil {
			return nil, err
		}
	}
	if k.book != nil && k.c.Mode == Weights {
		if err := k.book.Execute(p, quotes, now, k.c.Manifest.Costs.FeeRate, k.c.Manifest.Costs.SlippageRate); err != nil {
			return nil, err
		}
	}
	return fportfolio.NewTargetPortfolio(p.Spec(), effective)
}

// sinkQuotes returns quotes the sink may keep: live already holds a snapshot.
func (k *roundStep) sinkQuotes(quotes map[int32]backtest.Quote) map[int32]backtest.Quote {
	if k.live {
		return quotes
	}
	return copyQuotes(quotes)
}

// state reads the strategy state reported with an accepted target.
func (k *roundStep) state(ctx context.Context, now int64) (backtest.State, error) {
	if source, ok := k.sink.(StateSource); ok {
		return source.StrategyState(ctx, now)
	}
	if k.live {
		return backtest.State{}, errors.New("runner: live output needs reconciled strategy state")
	}
	if k.book != nil {
		return k.book.State(), nil
	}
	return backtest.State{}, nil
}

// targetAccepted reports an accepted weight target to the output.
func (k *roundStep) targetAccepted(ctx context.Context, p *fportfolio.TargetPortfolio, now int64) error {
	if k.out == nil {
		return nil
	}
	state, err := k.state(ctx, now)
	if err != nil {
		return err
	}
	return emitTargetAccepted(k.out, p, state, now)
}

// acceptProposal admits a policy proposal through the Book or the account owner.
func (k *roundStep) acceptProposal(ctx context.Context, pending *pendingProposal, quotes map[int32]backtest.Quote, now int64) (account.PolicyReceipt, error) {
	if k.book != nil {
		return k.book.AcceptProposal(pending.proposal, pending.version, pending.cursor, quotes, now, k.c.Manifest.Costs.FeeRate, k.c.Manifest.Costs.SlippageRate)
	}
	return k.sink.(PolicySink).AcceptProposal(ctx, pending.proposal, pending.version, pending.cursor, k.sinkQuotes(quotes), now)
}

// proposalAccepted reports an accepted allocation target to the output.
func (k *roundStep) proposalAccepted(ctx context.Context, target *fportfolio.PortfolioTarget, now int64) error {
	if k.out == nil || target == nil {
		return nil
	}
	state, err := k.state(ctx, now)
	if err != nil {
		return err
	}
	return emitAllocationAccepted(k.out, target, state, now)
}

// receiptError is the outcome of an admission attempt: stale evidence is
// retried at the next round, a send failure of an admitted plan is surfaced.
func receiptError(receipt account.PolicyReceipt, err error) error {
	if errors.Is(err, account.ErrPolicyEvidenceChanged) {
		err = nil
	}
	if err != nil {
		return err
	}
	return receipt.SendError
}

// roundPlan is the frozen identity of one decision: the evidence it was built
// on, its plan sequence and the ideal portfolio of the configured builder.
type roundPlan struct {
	evidence     fportfolio.PortfolioEvidence
	sequence     uint64
	nav          float64
	executableAt int64
	expireAt     int64
	ideal        *fportfolio.TargetPortfolio
	diags        []fportfolio.Diagnostic
}

// plan collects the policy evidence at now (policy runs only), advances the
// plan sequence past it and builds the ideal portfolio executable one latency
// after now.
func (k *roundStep) plan(ctx context.Context, frame fcore.Frame, universe fcore.Universe, sequence uint64, nav float64, now, expireAt int64) (pl roundPlan, err error) {
	if k.policy != nil {
		pl.evidence, err = policyEvidence(ctx, k.sink, k.book, now)
		if err != nil {
			return pl, err
		}
		sequence = max(sequence, pl.evidence.PlanSequence+1)
	}
	pl.sequence, pl.nav, pl.executableAt, pl.expireAt = sequence, nav, now+k.c.LatencyMS, expireAt
	pl.ideal, pl.diags, err = k.engine.buildPortfolio(frame, universe, sequence, nav, pl.executableAt, expireAt)
	return pl, err
}

func (k *roundStep) spec(frame fcore.Frame, universe fcore.Universe, pl roundPlan) fportfolio.PortfolioSpec {
	return k.engine.portfolioSpec(frame, universe, pl.sequence, pl.nav, pl.executableAt, pl.expireAt)
}

// navAt is the strategy NAV: the reconciled account NAV when the sink has one,
// else the Book NAV, else the initial NAV.
func (k *roundStep) navAt(ctx context.Context, now int64) (float64, error) {
	if source, ok := k.sink.(BudgetSource); ok {
		return source.StrategyNAV(ctx, now)
	}
	if k.book != nil {
		return k.book.State().NAV, nil
	}
	return k.c.InitialNAV, nil
}

// monitor runs the risk-only policy step of an incomplete round: only expiry
// and hard exits are checked, no ranking. It returns the candidate and the plan
// sequence it consumed.
func (k *roundStep) monitor(ctx context.Context, universe fcore.Universe, grid, now, expireAt int64, sequence uint64, quotes map[int32]backtest.Quote) (candidate *pendingProposal, evidence fportfolio.PortfolioEvidence, next uint64, err error) {
	evidence, err = policyEvidence(ctx, k.sink, k.book, now)
	if err != nil {
		return nil, evidence, 0, err
	}
	next = max(sequence+1, evidence.PlanSequence+1)
	nav, err := k.navAt(ctx, now)
	if err != nil {
		return nil, evidence, 0, err
	}
	frame, err := policyMonitoringFrame(k.engine.plan.Hash(), grid, now, evidence)
	if err != nil {
		return nil, evidence, 0, err
	}
	sp := k.engine.portfolioSpec(frame, universe, next, nav, now+k.c.LatencyMS, expireAt)
	candidate, err = k.policy.propose(ctx, *k.c, frame, universe, nil, sp, grid, evidence, quotes, true)
	if err != nil {
		return nil, evidence, 0, err
	}
	reasons := append(candidate.proposal.Reasons, fportfolio.Diagnostic{Code: "policy-monitor-incomplete", Detail: "only expiry and hard exits checked; no ordinary ranking step"})
	if err = emitAllocationDecision(k.out, frame, candidate.proposal.Target, reasons); err != nil {
		return nil, evidence, 0, err
	}
	return candidate, evidence, next, nil
}
