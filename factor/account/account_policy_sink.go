package faccount

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"sort"

	"github.com/banbox/banbot/pkg/stats"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/factor/backtest"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
)

type policySinkCheckpoint struct {
	Version            int                         `json:"version"`
	State              json.RawMessage             `json:"state"`
	Target             *fportfolio.PortfolioTarget `json:"target,omitempty"`
	Sequence           uint64                      `json:"sequence"`
	SIDMap             map[int32]string            `json:"sid_map,omitempty"`
	Instruments        map[int32]ledger.Instrument `json:"instruments,omitempty"`
	FundingInstruments map[int32]ledger.Instrument `json:"funding_instruments,omitempty"`
}
type accountAcceptedProposal struct {
	Hash [32]byte
}

const MaxAccountAcceptedPolicyCache = 64

func (s *AccountSink) CancelIncreasingPending(ctx context.Context, sids []int32, now int64) error {
	ids := make([]string, 0, len(sids))
	for _, sid := range sids {
		i, ok := s.Instruments[sid]
		if !ok {
			return errors.New("runner: cancellation instrument SID missing")
		}
		ids = append(ids, i.ID)
	}
	return s.application().CancelPolicyEntriesContext(ctx, ledger.StrategyID(s.StrategyID), ids, now)
}

func (s *AccountSink) PolicyEvidence(ctx context.Context, now int64) (fportfolio.PortfolioEvidence, error) {
	e, err := s.application().PolicyEvidenceContext(ctx, ledger.StrategyID(s.StrategyID))
	if err != nil {
		return fportfolio.PortfolioEvidence{}, err
	}
	result := fportfolio.PortfolioEvidence{Positions: map[int32]fportfolio.PositionEvidence{}, Marks: map[int32]string{}, StateVersion: e.State.Version, LedgerCursor: uint64(e.Snapshot.Checkpoint)}
	byID := map[string]int32{}
	for sid, i := range s.Instruments {
		byID[i.ID] = sid
	}
	for _, lot := range e.Snapshot.Lots {
		if lot.Strategy != ledger.StrategyID(s.StrategyID) {
			continue
		}
		sid, ok := byID[lot.Instrument.ID]
		if !ok {
			return result, errors.New("runner: policy position lacks execution SID")
		}
		p := result.Positions[sid]
		qty := dnum.NewFromInt(lot.SignedSteps).Mul(lot.Instrument.ContractSize).Mul(lot.Instrument.QuantityStep)
		old, _ := dnum.NewFromString(p.Quantity)
		p.Quantity = old.Add(qty).String()
		p.Quantum = lot.Instrument.QuantityStep.Mul(lot.Instrument.ContractSize).String()
		at := e.FirstFillMS[lot.ID]
		if p.FirstFillTime == 0 || at != 0 && at < p.FirstFillTime {
			p.FirstFillTime = at
		}
		result.Positions[sid] = p
	}
	for _, order := range e.Snapshot.Orders {
		sid, known := byID[order.Intent.Instrument.ID]
		for _, a := range order.Intent.Allocations {
			if a.Strategy != ledger.StrategyID(s.StrategyID) {
				continue
			}
			remaining := a.Steps - order.AllocationFilled[a.ID]
			if remaining <= 0 {
				continue
			}
			if !known {
				return result, errors.New("runner: policy order lacks execution SID")
			}
			p := result.Positions[sid]
			qty := dnum.NewFromInt(remaining).Mul(order.Intent.Instrument.ContractSize).Mul(order.Intent.Instrument.QuantityStep)
			if a.Side == ledger.Sell {
				qty = qty.Neg()
			}
			pending, _ := dnum.NewFromString(p.PendingQuantity)
			p.PendingQuantity = pending.Add(qty).String()
			p.Quantum = order.Intent.Instrument.QuantityStep.Mul(order.Intent.Instrument.ContractSize).String()
			p.IncreasingPending = p.IncreasingPending || a.Kind == ledger.EntryIntent
			p.PendingUnknown = p.PendingUnknown || order.State == ledger.OrderUnknown || order.State == ledger.OrderSending || order.State == ledger.OrderCancelPending
			if p.Quantity == "" {
				p.Quantity = "0"
			}
			result.Positions[sid] = p
		}
	}
	for sid, p := range result.Positions {
		if p.PendingQuantity == "" {
			p.PendingQuantity = "0"
		}
		result.Positions[sid] = p
	}
	for _, intent := range e.PendingIntents {
		remaining := intent.QuantitySteps - intent.FilledSteps - intent.ReservedSteps
		if remaining <= 0 {
			continue
		}
		sid, ok := byID[intent.Instrument]
		if !ok {
			return result, errors.New("runner: pending policy intent lacks SID")
		}
		i := s.Instruments[sid]
		qty := dnum.NewFromInt(remaining).Mul(i.ContractSize).Mul(i.QuantityStep)
		if intent.Side == ledger.Sell {
			qty = qty.Neg()
		}
		p := result.Positions[sid]
		pending, _ := dnum.NewFromString(p.PendingQuantity)
		p.PendingQuantity = pending.Add(qty).String()
		p.Quantum = i.ContractSize.Mul(i.QuantityStep).String()
		p.IncreasingPending = p.IncreasingPending || intent.Kind == ledger.EntryIntent
		if p.Quantity == "" {
			p.Quantity = "0"
		}
		result.Positions[sid] = p
	}
	for _, fill := range e.Fills {
		sid, ok := byID[fill.Instrument.ID]
		if !ok {
			continue
		}
		p := result.Positions[sid]
		qty := dnum.NewFromInt(fill.QuantityDelta).Mul(fill.Instrument.QuantityStep).Mul(fill.Instrument.ContractSize)
		p.FillEvents = append(p.FillEvents, fportfolio.PositionFillEvidence{Quantity: qty.String(), LedgerCursor: fill.Cursor, PlanSequence: fill.PlanSequence, AtMS: fill.AtMS})
		result.Positions[sid] = p
	}
	risk, err := s.application().AccountRisk(ctx, now)
	if err != nil {
		return result, err
	}
	for id, mark := range risk.Marks {
		if sid, ok := byID[id]; ok {
			result.Marks[sid] = mark.String()
		}
	}
	if e.State.Version > 0 {
		var checkpoint policySinkCheckpoint
		if err := json.Unmarshal(e.State.Payload, &checkpoint); err != nil {
			return result, err
		}
		if checkpoint.Version != 1 {
			return result, errors.New("runner: unsupported policy checkpoint version")
		}
		result.State = append(json.RawMessage(nil), checkpoint.State...)
		result.PlanSequence = checkpoint.Sequence
		if checkpoint.Target != nil {
			result.Previous, err = fportfolio.NewPortfolioTarget(checkpoint.Target.Spec(), checkpoint.Target.Allocations())
			if err != nil {
				return result, err
			}
		}
		s.PreviousAllocation = checkpoint.Target
	}
	return result, nil
}

func (s *AccountSink) RestorePolicy(ctx context.Context, name string) (json.RawMessage, uint64, uint64, error) {
	if name != "" && name != account.PolicyCheckpointName {
		return nil, 0, 0, errors.New("runner: unsupported policy checkpoint name")
	}
	e, err := s.application().PolicyEvidenceContext(ctx, ledger.StrategyID(s.StrategyID))
	if err != nil {
		return nil, 0, 0, err
	}
	if e.State.Version == 0 {
		return nil, 0, 0, nil
	}
	var checkpoint policySinkCheckpoint
	if err := json.Unmarshal(e.State.Payload, &checkpoint); err != nil {
		return nil, 0, 0, err
	}
	if checkpoint.Version != 1 {
		return nil, 0, 0, errors.New("runner: unsupported policy checkpoint version")
	}
	s.PreviousAllocation = checkpoint.Target
	return append(json.RawMessage(nil), checkpoint.State...), e.State.Version, checkpoint.Sequence, nil
}

func (s *AccountSink) AcceptProposal(ctx context.Context, proposal fportfolio.PortfolioProposal, stateVersion, ledgerCursor uint64, quotes map[int32]backtest.Quote, now int64) (account.PolicyReceipt, error) {
	if !json.Valid(proposal.NextState) || ledgerCursor > math.MaxInt64 {
		return account.PolicyReceipt{}, errors.New("runner: invalid policy proposal evidence")
	}
	id := proposal.AcceptanceID
	if proposal.Target != nil {
		id = proposal.Target.ID()
	}
	if id == "" {
		return account.PolicyReceipt{}, errors.New("runner: missing proposal acceptance identity")
	}
	body, err := json.Marshal(struct {
		Proposal        fportfolio.PortfolioProposal
		Version, Cursor uint64
	}{proposal, stateVersion, ledgerCursor})
	if err != nil {
		return account.PolicyReceipt{}, err
	}
	hash := sha256.Sum256(body)
	if previous, ok := s.AcceptedPolicy[id]; ok {
		if hash != previous.Hash {
			return account.PolicyReceipt{}, errors.New("runner: proposal identity reused with changed state")
		}
	}
	proposalHash := hex.EncodeToString(hash[:])
	if receipt, found, err := s.application().ResumePolicyContext(ctx, ledger.StrategyID(s.StrategyID), id, proposalHash, now); err != nil || found {
		if err == nil && receipt.Accepted {
			_, _, _, err = s.RestorePolicy(ctx, account.PolicyCheckpointName)
		}
		return receipt, err
	}
	request := account.PolicyAcceptance{ID: id, ExpectedLedgerCursor: int64(ledgerCursor), DecisionMS: proposal.DecisionTime, ExpiresMS: proposal.ExpireAt}
	checkpoint := policySinkCheckpoint{Version: 1, State: proposal.NextState, Target: s.PreviousAllocation, SIDMap: s.PolicySIDMap, Instruments: s.Instruments, FundingInstruments: s.FundingInstruments}
	if checkpoint.Target != nil {
		checkpoint.Sequence = checkpoint.Target.Spec().PlanSequence
	}
	checkpoint.Sequence = max(checkpoint.Sequence, proposal.PlanSequence)
	if proposal.Target == nil && proposal.ExpireAt > 0 && (now < proposal.DecisionTime || now >= proposal.ExpireAt) {
		return account.PolicyReceipt{}, errors.New("runner: state-only proposal outside acceptance window")
	}
	if proposal.Target != nil {
		if now, err = s.stageTargetProposal(ctx, proposal.Target, stateVersion, ledgerCursor, quotes, now, id, &request, &checkpoint); err != nil {
			return account.PolicyReceipt{}, err
		}
	}
	payload, err := json.Marshal(checkpoint)
	if err != nil {
		return account.PolicyReceipt{}, err
	}
	if len(payload) > account.MaxPolicyStateBytes {
		return account.PolicyReceipt{}, errors.New("runner: encoded policy checkpoint exceeds bounded owner storage")
	}
	request.Checkpoints = []account.PolicyCheckpoint{{Strategy: ledger.StrategyID(s.StrategyID), ExpectedVersion: stateVersion, Payload: payload, PlanSequence: checkpoint.Sequence, ProposalHash: proposalHash}}
	receipt, err := s.application().AcceptPolicyBatchContext(ctx, request, now)
	if receipt.Accepted {
		s.PreviousAllocation = checkpoint.Target
		s.rememberAcceptedPolicy(id, hash)
	}
	return receipt, err
}

// rememberAcceptedPolicy records an accepted proposal hash in the bounded FIFO replay cache.
func (s *AccountSink) rememberAcceptedPolicy(id string, hash [32]byte) {
	if s.AcceptedPolicy == nil {
		s.AcceptedPolicy = map[string]accountAcceptedProposal{}
		s.AcceptedPolicyOrder = nil
	}
	if len(s.AcceptedPolicyOrder) == MaxAccountAcceptedPolicyCache {
		delete(s.AcceptedPolicy, s.AcceptedPolicyOrder[0])
		copy(s.AcceptedPolicyOrder, s.AcceptedPolicyOrder[1:])
		s.AcceptedPolicyOrder = s.AcceptedPolicyOrder[:len(s.AcceptedPolicyOrder)-1]
	}
	s.AcceptedPolicy[id] = accountAcceptedProposal{Hash: hash}
	s.AcceptedPolicyOrder = append(s.AcceptedPolicyOrder, id)
}

// stageTargetProposal validates a target proposal against the account, checks removed zero SIDs, builds the
// executable rebalance request and the next checkpoint target. It returns the possibly advanced clock.
func (s *AccountSink) stageTargetProposal(ctx context.Context, p *fportfolio.PortfolioTarget, stateVersion, ledgerCursor uint64, quotes map[int32]backtest.Quote, now int64, id string, request *account.PolicyAcceptance, checkpoint *policySinkCheckpoint) (int64, error) {
	sp := p.Spec()
	request.DecisionMS, request.ExpiresMS = sp.DecisionTime, sp.ExpireAt
	if sp.AccountID != s.AccountID || sp.StrategyID != s.StrategyID || sp.Budget.Currency != s.Currency || now < sp.ExecutableAt || now >= sp.ExpireAt {
		return now, errors.New("runner: allocation/account identity or execution window mismatch")
	}
	effective, err := p.EffectiveAllocations(s.PreviousAllocation)
	if err != nil {
		return now, err
	}
	declared := make([]int32, 0, len(s.Instruments))
	for sid := range s.Instruments {
		declared = append(declared, sid)
	}
	omissions := fportfolio.FullZeroOmissions(p, s.PreviousAllocation, declared)
	if len(omissions) > 0 {
		if err := s.checkRemovedZeroSIDs(ctx, omissions, stateVersion, ledgerCursor); err != nil {
			return now, err
		}
		for sid := range omissions {
			delete(effective, sid)
		}
	}
	targets := effective
	if sp.Mode == fportfolio.Patch {
		targets = p.Allocations()
	}
	update := account.StrategyRebalance{Strategy: ledger.StrategyID(s.StrategyID), PlanID: id, DecisionMS: now, ExpiresMS: sp.ExpireAt, Mode: account.StrategyTargetsFull}
	if sp.Mode == fportfolio.Patch {
		update.Mode = account.StrategyTargetsPatch
	}
	sids := make([]int32, 0, len(targets))
	for sid := range targets {
		sids = append(sids, sid)
	}
	sort.Slice(sids, func(i, j int) bool { return sids[i] < sids[j] })
	for _, sid := range sids {
		if now, err = s.rebalanceInstrument(ctx, sid, targets[sid], sp, quotes, now, &update); err != nil {
			return now, err
		}
	}
	request.Updates = []account.StrategyRebalance{update}
	checkpoint.Target, err = fportfolio.NewPortfolioTarget(sp, effective)
	if err != nil {
		return now, err
	}
	checkpoint.Sequence = sp.PlanSequence
	return now, nil
}

// checkRemovedZeroSIDs rejects a full target that drops SIDs which still hold lots, in-flight orders or
// unsettled intents in the owner's committed evidence.
func (s *AccountSink) checkRemovedZeroSIDs(ctx context.Context, omissions map[int32]bool, stateVersion, ledgerCursor uint64) error {
	ownerEvidence, err := s.application().PolicyEvidenceContext(ctx, ledger.StrategyID(s.StrategyID))
	if err != nil {
		return err
	}
	if ownerEvidence.Snapshot.Checkpoint != int64(ledgerCursor) || ownerEvidence.State.Version != stateVersion {
		return account.ErrPolicyEvidenceChanged
	}
	var previousCheckpoint policySinkCheckpoint
	if ownerEvidence.State.Version > 0 {
		if err := json.Unmarshal(ownerEvidence.State.Payload, &previousCheckpoint); err != nil {
			return err
		}
	}
	for sid := range omissions {
		lotID := ledger.VirtualLotID(fmt.Sprintf("factor:%d", sid))
		instrumentID := previousCheckpoint.Instruments[sid].ID
		matches := func(lot ledger.VirtualLotID, instrument string) bool {
			return lot == lotID || instrumentID != "" && instrument == instrumentID
		}
		for _, lot := range ownerEvidence.Snapshot.Lots {
			if lot.Strategy == ledger.StrategyID(s.StrategyID) && lot.SignedSteps != 0 && matches(lot.ID, lot.Instrument.ID) {
				return errors.New("runner: removed zero SID still has a position; retain execution subscriptions")
			}
		}
		for _, order := range ownerEvidence.Snapshot.Orders {
			for _, a := range order.Intent.Allocations {
				if a.Strategy == ledger.StrategyID(s.StrategyID) && a.Steps > order.AllocationFilled[a.ID] && matches(a.Lot, order.Intent.Instrument.ID) {
					return errors.New("runner: removed zero SID still has inflight orders; retain execution subscriptions")
				}
			}
		}
		for _, intent := range ownerEvidence.PendingIntents {
			if intent.QuantitySteps > intent.FilledSteps && matches(intent.Lot, intent.Instrument) {
				return errors.New("runner: removed zero SID still has unsettled intent; retain execution subscriptions")
			}
		}
	}
	return nil
}

// rebalanceInstrument appends the executable target of one SID to update (settled options at zero are
// skipped) and returns the possibly advanced clock.
func (s *AccountSink) rebalanceInstrument(ctx context.Context, sid int32, a fportfolio.Allocation, sp fportfolio.PortfolioSpec, quotes map[int32]backtest.Quote, now int64, update *account.StrategyRebalance) (int64, error) {
	i, ok := s.Instruments[sid]
	if !ok || i.SettlementCurrency != s.Currency {
		return now, errors.New("runner: allocation instrument/budget mismatch")
	}
	if err := i.Validate(); err != nil {
		return now, err
	}
	if done, err := s.settledOption(ctx, i, now); err != nil {
		return now, err
	} else if done {
		value, parseErr := dnum.NewFromString(a.Value)
		if parseErr != nil {
			return now, parseErr
		}
		if !value.IsZero() {
			return now, errors.New("runner: allocation attempts to resurrect settled option")
		}
		return now, nil
	}
	q, ok := quotes[sid]
	visible, price, now, err := s.allocationQuote(ctx, i, q, ok, sp, now, update)
	if err != nil {
		return now, err
	}
	qty, err := dnum.NewFromString(a.Value)
	if err != nil {
		return now, err
	}
	switch a.Basis {
	case fportfolio.NAVFraction:
		qty = qty.Mul(dnum.NewFromFloat(sp.Budget.NAV)).Div(price)
	case fportfolio.AbsoluteQuantity:
	default:
		return now, errors.New("runner: unsupported allocation units")
	}
	// Values are base asset units; quantity steps are contract units.
	steps, err := ledger.QuantitySteps(qty.Div(i.ContractSize), i.QuantityStep)
	if err != nil {
		return now, err
	}
	update.Requests = append(update.Requests, ledger.InstrumentRebalance{Instrument: i, Targets: []ledger.ExecutableTarget{{Strategy: ledger.StrategyID(s.StrategyID), Lot: ledger.VirtualLotID(fmt.Sprintf("factor:%d", sid)), SignedSteps: steps, SourceSequence: sp.PlanSequence}}, Quote: visible})
	return now, nil
}

// allocationQuote validates the executable quote of an allocation and, when a live VisibleQuote source is
// configured, replaces it with the fresh bid/ask (advancing now and update.DecisionMS). price is the
// conversion price for NAV-fraction targets.
func (s *AccountSink) allocationQuote(ctx context.Context, i ledger.Instrument, q backtest.Quote, ok bool, sp fportfolio.PortfolioSpec, now int64, update *account.StrategyRebalance) (ledger.VisibleQuote, dnum.Dec, int64, error) {
	if !ok || q.AtMS < sp.ExecutableAt || q.AtMS <= sp.DecisionTime || q.AvailableAt > now || q.AvailableAt < q.AtMS || q.AtMS > now || q.Price <= 0 || !stats.IsFinite(q.Price) {
		return ledger.VisibleQuote{}, dnum.Dec{}, now, errors.New("runner: unavailable allocation executable quote")
	}
	price := dnum.NewFromFloat(q.Price)
	bid, ask := price, price
	if q.Bid > 0 && q.Ask >= q.Bid && !math.IsInf(q.Bid, 0) && !math.IsInf(q.Ask, 0) {
		bid, ask = dnum.NewFromFloat(q.Bid), dnum.NewFromFloat(q.Ask)
	} else if s.Paper == nil && s.VisibleQuote == nil {
		return ledger.VisibleQuote{}, dnum.Dec{}, now, errors.New("runner: live allocation requires bid/ask")
	}
	visible := ledger.VisibleQuote{Bid: bid, Ask: ask, AtMS: q.AtMS, ReceivedMS: q.AvailableAt, ValidUntilMS: sp.ExpireAt, Bar: q.AtMS}
	if s.VisibleQuote == nil {
		return visible, price, now, nil
	}
	if s.Clock == nil {
		return visible, price, now, errors.New("runner: live allocation needs completion clock")
	}
	visible, err := s.VisibleQuote(ctx, i.ID, now)
	if err != nil {
		return visible, price, now, err
	}
	now = max(now, s.Clock())
	visible.ValidUntilMS = min(visible.ValidUntilMS, sp.ExpireAt)
	if !visible.Bid.IsPositive() || visible.Ask.LessThan(visible.Bid) || visible.AtMS < sp.ExecutableAt || visible.AtMS > visible.ReceivedMS || visible.ReceivedMS > now || visible.ValidUntilMS <= now || now >= sp.ExpireAt {
		return visible, price, now, errors.New("runner: stale allocation bid/ask")
	}
	price = visible.Bid.Add(visible.Ask).Mul(dnum.RequireFromString("0.5")).Div(i.PriceTick).Floor().Mul(i.PriceTick)
	if price.LessThan(visible.Bid) || price.GreaterThan(visible.Ask) {
		return visible, price, now, errors.New("runner: bid/ask has no execution tick")
	}
	update.DecisionMS = now
	return visible, price, now, nil
}

// LoadPolicyCheckpoint reads the committed policy evidence of strategy and the policy checkpoint inside it
// (the zero checkpoint when none exists).
func (s *AccountSink) LoadPolicyCheckpoint(ctx context.Context, strategy string) (policySinkCheckpoint, account.PolicyEvidence, error) {
	var checkpoint policySinkCheckpoint
	evidence, err := s.application().PolicyEvidenceContext(ctx, ledger.StrategyID(strategy))
	if err != nil {
		return checkpoint, evidence, err
	}
	if evidence.State.Version > 0 {
		if err := json.Unmarshal(evidence.State.Payload, &checkpoint); err != nil {
			return checkpoint, evidence, err
		}
		if checkpoint.Version != 1 {
			return checkpoint, evidence, errors.New("runner: unsupported policy scope checkpoint")
		}
	}
	return checkpoint, evidence, nil
}

// CopyForScope returns an independent sink for a successor generation: it shares the account and venue but not
// the accepted-policy cache, and owns copies of the instrument maps.
func (s *AccountSink) CopyForScope() *AccountSink {
	c := *s
	c.AcceptedPolicy = nil
	c.AcceptedPolicyOrder = nil
	c.Instruments = maps.Clone(s.Instruments)
	if c.Instruments == nil {
		c.Instruments = map[int32]ledger.Instrument{}
	}
	c.FundingInstruments = maps.Clone(s.FundingInstruments)
	if c.FundingInstruments == nil {
		c.FundingInstruments = map[int32]ledger.Instrument{}
	}
	return &c
}

// InheritPrevious seeds the previous target a successor generation reconciles against.
func (s *AccountSink) InheritPrevious(p *fportfolio.TargetPortfolio) { s.Previous = p }
