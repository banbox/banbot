package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strconv"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/factor/backtest"
	fcore "github.com/banbox/banbot/factor/core"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	fstore "github.com/banbox/banbot/factor/store"
)

// PolicySink atomically admits the complete proposal through the account owner.
// A receipt remains accepted even when sending the admitted plan fails.
type PolicySink interface {
	PolicyEvidence(context.Context, int64) (fportfolio.PortfolioEvidence, error)
	AcceptProposal(context.Context, fportfolio.PortfolioProposal, uint64, uint64, map[int32]backtest.Quote, int64) (account.PolicyReceipt, error)
}

type AllocationOutput interface {
	DecisionAllocation(fcore.Frame, *fportfolio.PortfolioTarget, []fportfolio.Diagnostic) error
	AllocationAccepted(*fportfolio.PortfolioTarget, backtest.State, int64) error
}

type policyRun struct {
	policy       fportfolio.PortfolioPolicy
	allocCfg     fportfolio.AllocationConfig
	comboCols    []string
	riskTracker  *riskHistoryTracker
	lastBeta     map[int32]float64
	lastBarGrid  int64
	lastBarClose map[int32]float64
	lastBarHigh  map[int32]float64
	lastBarLow   map[int32]float64
	state        json.RawMessage
	version      uint64
	previous     *fportfolio.PortfolioTarget
	sequence     uint64
}
type pendingProposal struct {
	proposal        fportfolio.PortfolioProposal
	version, cursor uint64
	frame           fcore.Frame
	universe        fcore.Universe
	ideal           *fportfolio.TargetPortfolio
	spec            fportfolio.PortfolioSpec
	grid            int64
	noop            bool
	riskOnly        bool
}

func newPolicyRun(c Config, comboCols ...string) (*policyRun, error) {
	if c.Manifest.Portfolio.EffectivePolicy() == "" {
		return nil, nil
	}
	config, err := c.Manifest.Portfolio.PolicyConfig()
	if err != nil {
		return nil, err
	}
	policy, err := c.registry().NewPortfolioPolicy(config)
	if err != nil {
		return nil, err
	}
	return &policyRun{
		policy:      policy,
		allocCfg:    config.Allocation,
		comboCols:   append([]string(nil), comboCols...),
		riskTracker: newRiskHistoryTracker(config.Allocation.EffectiveRiskWindow()),
		lastBeta:    map[int32]float64{},
	}, nil
}

func policyEvidence(ctx context.Context, sink Sink, book *backtest.Book, now int64) (fportfolio.PortfolioEvidence, error) {
	if source, ok := sink.(PolicySink); ok {
		return source.PolicyEvidence(ctx, now)
	}
	if book != nil {
		return book.PolicyEvidence(now)
	}
	return fportfolio.PortfolioEvidence{}, errors.New("runner: portfolio policy requires an explicit position evidence source")
}

func (p *policyRun) propose(ctx context.Context, c Config, frame fcore.Frame, universe fcore.Universe, ideal *fportfolio.TargetPortfolio, spec fportfolio.PortfolioSpec, grid int64, evidence fportfolio.PortfolioEvidence, quotes map[int32]backtest.Quote, riskOnly bool) (*pendingProposal, error) {
	if evidence.StateVersion != p.version {
		p.state = append(json.RawMessage(nil), evidence.State...)
		p.version = evidence.StateVersion
		p.previous = evidence.Previous
		p.sequence = evidence.PlanSequence
	}
	marks := map[int32]float64{}
	for sid, q := range quotes {
		if q.Price > 0 {
			marks[sid] = q.Price
		}
	}
	for sid, value := range evidence.Marks {
		mark, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return nil, fmt.Errorf("runner: invalid policy mark SID %d: %w", sid, err)
		}
		marks[sid] = mark
	}
	names := maps.Clone(c.Snapshot.SIDMap)
	if names == nil {
		names = map[int32]string{}
	}
	for sid, i := range c.Execution.Instruments {
		// Configuration uses data symbols; execution IDs may be different.
		if names[sid] == "" {
			names[sid] = i.ID
		}
	}
	// Mapping identity is independent of ordinary Universe membership revisions.
	mappingVersion := c.PolicySIDMappingVersion
	if mappingVersion == "" {
		mappingVersion = "sid-v1"
	}
	context := fportfolio.PortfolioContext{Frame: fcore.CloneFrame(frame), Universe: fcore.CloneUniverse(universe), Ideal: ideal, Spec: spec, GridTime: grid, BarMillis: c.DecisionInterval, ScoreName: "score", Positions: fportfolio.ClonePositionEvidence(evidence.Positions), Marks: marks, AssetNames: names, SIDMappingVersion: mappingVersion, StateVersion: evidence.StateVersion, LedgerCursor: evidence.LedgerCursor, Previous: p.previous}
	if !riskOnly && p.lastBarGrid == grid {
		context.BarClose = maps.Clone(p.lastBarClose)
		context.BarHigh = maps.Clone(p.lastBarHigh)
		context.BarLow = maps.Clone(p.lastBarLow)
	}
	if c.PortfolioBuilder != nil || (c.Manifest.Portfolio.Builder != "" && c.Manifest.Portfolio.Builder != "top-bottom-k-v1") {
		context.PreserveIdealWeights = c.Manifest.Portfolio.Allocation == nil
	} else {
		context.Ideal = nil
	}
	p.populateRiskContext(&context, frame, riskOnly)
	if c.PolicyContext != nil {
		if err := c.PolicyContext(ctx, &context); err != nil {
			return nil, err
		}
	}
	context.RiskOnly = riskOnly
	if riskOnly {
		context.Ideal = nil
		context.Frame.Values = map[string]map[int32]fcore.Numeric{}
	}
	proposal, err := p.policy.Propose(context, append(json.RawMessage(nil), p.state...))
	if err != nil {
		return nil, err
	}
	proposal.PlanSequence = spec.PlanSequence
	proposal.DecisionTime = spec.DecisionTime
	proposal.ExpireAt = spec.ExpireAt
	if len(proposal.NextState) > fportfolio.MaxPortfolioStateBytes || !json.Valid(proposal.NextState) {
		return nil, errors.New("runner: policy returned invalid or oversized checkpoint")
	}
	noop := proposal.Target == nil && proposal.AcceptanceID == "" && bytes.Equal(proposal.NextState, p.state)
	if !noop && proposal.Target == nil && proposal.AcceptanceID == "" {
		return nil, errors.New("runner: state-only proposal requires acceptance identity")
	}
	if proposal.Target != nil {
		got := proposal.Target.Spec()
		if got.StrategyID != spec.StrategyID || got.AccountID != spec.AccountID || got.PlanSequence != spec.PlanSequence || got.PlanHash != spec.PlanHash || got.SnapshotID != spec.SnapshotID || got.Budget != spec.Budget || got.ExecutableAt != spec.ExecutableAt || got.ExpireAt != spec.ExpireAt {
			return nil, errors.New("runner: policy changed frozen target identity")
		}
	}
	return &pendingProposal{proposal: proposal, version: evidence.StateVersion, cursor: evidence.LedgerCursor, frame: fcore.CloneFrame(frame), universe: fcore.CloneUniverse(universe), ideal: ideal, spec: spec, grid: grid, noop: noop, riskOnly: riskOnly}, nil
}

type PolicyReconciler interface {
	CancelIncreasingPending(context.Context, []int32, int64) error
}

func (p *policyRun) refresh(ctx context.Context, c Config, pending *pendingProposal, sink Sink, book *backtest.Book, quotes map[int32]backtest.Quote, now int64) (*pendingProposal, error) {
	if len(pending.proposal.ReconcileSIDs) > 0 {
		if reconciler, ok := sink.(PolicyReconciler); ok {
			if err := reconciler.CancelIncreasingPending(ctx, pending.proposal.ReconcileSIDs, now); err != nil {
				return nil, err
			}
		}
	}
	evidence, err := policyEvidence(ctx, sink, book, now)
	if err != nil {
		return nil, err
	}
	if evidence.StateVersion == pending.version && evidence.LedgerCursor == pending.cursor && len(pending.proposal.ReconcileSIDs) == 0 {
		return pending, nil
	}
	// Recompute with the same visible factor frame and the current execution facts.
	// NAV and identity stay frozen for this proposal; changing market facts are
	// checked once again by the serialized owner during admission.
	return p.propose(ctx, c, pending.frame, pending.universe, pending.ideal, pending.spec, pending.grid, evidence, quotes, pending.riskOnly)
}

func policyMonitoringFrame(planHash string, grid, now int64, evidence fportfolio.PortfolioEvidence) (fcore.Frame, error) {
	id, err := fstore.ContentHash(struct {
		Kind                       string
		GridTime, DecisionTime     int64
		StateVersion, LedgerCursor uint64
	}{"portfolio-risk-monitor-v1", grid, now, evidence.StateVersion, evidence.LedgerCursor})
	return fcore.Frame{GridTime: grid, DecisionTime: now, SnapshotID: id, PlanHash: planHash, Values: map[string]map[int32]fcore.Numeric{}}, err
}

func (p *policyRun) accepted(pending *pendingProposal) error {
	var next *fportfolio.PortfolioTarget
	if target := pending.proposal.Target; target != nil {
		effective, err := target.EffectiveAllocations(p.previous)
		if err != nil {
			return err
		}
		next, err = fportfolio.NewPortfolioTarget(target.Spec(), effective)
		if err != nil {
			return err
		}
	}
	p.state = append(json.RawMessage(nil), pending.proposal.NextState...)
	p.version = pending.version + 1
	if next != nil {
		p.previous = next
	}
	p.sequence = max(p.sequence, pending.proposal.PlanSequence)
	return nil
}

func proposalReady(ctx context.Context, sink Sink, p *pendingProposal, previous *fportfolio.PortfolioTarget, quotes map[int32]backtest.Quote, now int64, declared []int32, books ...*backtest.Book) (bool, error) {
	if p.noop {
		return false, nil
	}
	if p.proposal.Target == nil {
		return true, nil
	}
	sp := p.proposal.Target.Spec()
	if now < sp.ExecutableAt {
		return false, nil
	}
	allocations, err := p.proposal.Target.EffectiveAllocations(previous)
	if err != nil {
		return false, err
	}
	if sp.Mode == fportfolio.Patch {
		allocations = p.proposal.Target.Allocations()
	}
	omitted := fportfolio.FullZeroOmissions(p.proposal.Target, previous, declared)
	for sid := range allocations {
		var book *backtest.Book
		if len(books) > 0 {
			book = books[0]
		}
		settled, err := terminalQuoteExempt(ctx, sink, book, sid, allocations[sid].Value == "0")
		if !settled && err == nil {
			settled, err = optionQuoteExempt(ctx, sink, sid, allocations[sid].Value == "0", now)
		}
		if err != nil {
			return false, err
		}
		if settled {
			continue
		}
		if omitted[sid] {
			continue
		}
		q, ok := quotes[sid]
		if !ok || q.AtMS < sp.ExecutableAt || q.AvailableAt > now {
			return false, nil
		}
	}
	return true, nil
}

func emitAllocationDecision(out Output, frame fcore.Frame, target *fportfolio.PortfolioTarget, diagnostics []fportfolio.Diagnostic) error {
	if out == nil {
		return nil
	}
	if consumer, ok := out.(AllocationOutput); ok {
		return consumer.DecisionAllocation(fcore.CloneFrame(frame), target, diagnostics)
	}
	var weight *fportfolio.TargetPortfolio
	var err error
	if target != nil {
		weight, err = target.AsWeightPortfolio()
		if err != nil {
			return errors.New("runner: output does not support quantity allocation targets")
		}
	}
	return out.Decision(fcore.CloneFrame(frame), weight, diagnostics)
}
func emitAllocationAccepted(out Output, target *fportfolio.PortfolioTarget, state backtest.State, now int64) error {
	if out == nil || target == nil {
		return nil
	}
	if consumer, ok := out.(AllocationOutput); ok {
		return consumer.AllocationAccepted(target, state, now)
	}
	weight, err := target.AsWeightPortfolio()
	if err != nil {
		return errors.New("runner: output does not support quantity allocation targets")
	}
	return emitTargetAccepted(out, weight, state, now)
}

// Valuation weights are for research reports; execution consumes allocations.
func allocationWeights(target *fportfolio.PortfolioTarget, quotes map[int32]backtest.Quote) map[int32]float64 {
	if target == nil {
		return nil
	}
	weights := map[int32]float64{}
	for sid, a := range target.Allocations() {
		value, _ := strconv.ParseFloat(a.Value, 64)
		if a.Basis == fportfolio.AbsoluteQuantity {
			value = value * quotes[sid].Price / target.Spec().Budget.NAV
		}
		weights[sid] = value
	}
	return weights
}
