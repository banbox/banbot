package account

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"sort"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

const PolicyCheckpointName = "portfolio-policy-v1"

const MaxPolicyStateBytes = 1 << 20

type PolicyCheckpoint struct {
	Strategy        ledger.StrategyID
	Name            string
	ExpectedVersion uint64
	Payload         json.RawMessage
	PlanSequence    uint64
	ProposalHash    string
	// Remote state-only updates use the same writer lease as target commands.
	StrategyEpoch    uint64 `json:",omitempty"`
	StrategySequence uint64 `json:",omitempty"`
}

type PolicyAcceptance struct {
	ID                    string
	ExpectedLedgerCursor  int64
	DecisionMS, ExpiresMS int64
	Updates               []StrategyRebalance
	Checkpoints           []PolicyCheckpoint
}

type PolicyReceipt struct {
	Accepted bool
	PlanID   string
	Versions map[ledger.StrategyID]uint64
	// SendError cannot undo acceptance. Resume this plan instead of proposing
	// another identity or rolling lifecycle state backwards.
	SendError error `json:"-"`
}

type PolicyState struct {
	Version      uint64
	Payload      json.RawMessage
	LedgerCursor int64
	PlanSequence uint64
}

type acceptedPolicy struct {
	Hash           string
	Receipt        PolicyReceipt
	Cursor         int64
	Sequences      map[ledger.StrategyID]uint64
	ProposalHashes map[ledger.StrategyID]string
	TargetStrategy ledger.StrategyID
}

var ErrPolicyEvidenceChanged = errors.New("execution: policy evidence changed; propose again")

func readPolicyState(ctx context.Context, store *store.Store, strategy ledger.StrategyID, name string) (PolicyState, error) {
	var state PolicyState
	body, err := store.StrategyCheckpoint(ctx, strategy, name)
	if errors.Is(err, sql.ErrNoRows) {
		return state, nil
	}
	if err != nil {
		return state, err
	}
	err = json.Unmarshal(body, &state)
	if err == nil && (state.Version == 0 || !json.Valid(state.Payload) || len(state.Payload) > MaxPolicyStateBytes) {
		err = errors.New("execution: invalid portfolio policy state envelope")
	}
	return state, err
}

// AcceptPolicyBatchContext performs evidence validation, plan acceptance and
// all strategy state updates inside the serialized account owner. A nil target
// batch is an ordinary state transaction and never invents a zero order.
func (b *SharedAccountBorrow) AcceptPolicyBatchContext(callerCtx context.Context, request PolicyAcceptance, now int64) (PolicyReceipt, error) {
	var receipt PolicyReceipt
	err := b.Use(func(s *SharedAccount) error {
		ctx, done := JoinedOperationContext(b.Ctx, callerCtx)
		defer done()
		var err error
		receipt, err = s.acceptPolicy(ctx, request, now)
		return err
	})
	return receipt, err
}

// ResumePolicyContext checks immutable acceptance evidence in this strategy's
// owner scope. It sends only the previously frozen plan and never creates a
// plan or rewrites the current policy checkpoint.
func (b *SharedAccountBorrow) ResumePolicyContext(callerCtx context.Context, strategy ledger.StrategyID, id, proposalHash string, now int64) (PolicyReceipt, bool, error) {
	var receipt PolicyReceipt
	var found bool
	err := b.Use(func(s *SharedAccount) error {
		ctx, done := JoinedOperationContext(b.Ctx, callerCtx)
		defer done()
		if !s.Ready || !ledger.CanonicalID(string(strategy)) || !ledger.CanonicalID(id) || !ValidProposalHash(proposalHash) {
			return errors.New("execution: invalid policy resume identity")
		}
		body, err := s.AccountStore.StrategyCheckpoint(ctx, strategy, "policy-acceptance:"+id)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		found = true
		var accepted acceptedPolicy
		if err := json.Unmarshal(body, &accepted); err != nil {
			return err
		}
		if accepted.ProposalHashes[strategy] != proposalHash {
			return errors.New("execution: policy acceptance identity reused with different proposal")
		}
		if !accepted.Receipt.Accepted || accepted.Receipt.PlanID != id || accepted.Receipt.Versions[strategy] == 0 {
			return errors.New("execution: invalid persisted policy receipt")
		}
		receipt = accepted.Receipt
		if accepted.TargetStrategy == "" {
			return nil
		}
		body, err = s.AccountStore.StrategyCheckpoint(ctx, accepted.TargetStrategy, "target-revision:"+id)
		if err != nil {
			return err
		}
		var revision strategyRevision
		if err := json.Unmarshal(body, &revision); err != nil {
			return err
		}
		if revision.Empty {
			return nil
		}
		prepared, err := s.restorePreparedRebalance(ctx, id)
		if err != nil {
			return err
		}
		receipt.SendError = s.sendPreparedRebalance(prepared, now, ctx)
		return nil
	})
	return receipt, found, err
}

func ValidProposalHash(value string) bool {
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == sha256.Size
}

func (s *SharedAccount) acceptPolicy(ctx context.Context, request PolicyAcceptance, now int64) (PolicyReceipt, error) {
	return s.AcceptPolicyWithRecords(ctx, request, now, nil)
}

func (s *SharedAccount) AcceptPolicyWithRecords(ctx context.Context, request PolicyAcceptance, now int64, records []store.StrategyCheckpoint) (PolicyReceipt, error) {
	if !s.Ready || !ledger.CanonicalID(request.ID) || request.ExpectedLedgerCursor < 0 || len(request.Checkpoints) == 0 {
		return PolicyReceipt{}, errors.New("execution: invalid policy acceptance")
	}
	if err := normalizePolicyRequest(&request); err != nil {
		return PolicyReceipt{}, err
	}
	body, err := json.Marshal(request)
	if err != nil {
		return PolicyReceipt{}, err
	}
	digest := sha256.Sum256(body)
	hash := hex.EncodeToString(digest[:])
	strategy := request.Checkpoints[0].Strategy
	name := "policy-acceptance:" + request.ID
	if previous, err := s.AccountStore.StrategyCheckpoint(ctx, strategy, name); err == nil {
		return s.resumeAcceptedRequest(ctx, request, now, records, hash, name, previous)
	} else if !errors.Is(err, sql.ErrNoRows) {
		return PolicyReceipt{}, err
	}
	if request.ExpiresMS != 0 && (request.DecisionMS < 0 || request.ExpiresMS <= request.DecisionMS || now < request.DecisionMS || now >= request.ExpiresMS) {
		return PolicyReceipt{}, errors.New("execution: policy acceptance outside decision window")
	}
	receipt, err := s.checkPolicyEvidence(ctx, request)
	if err != nil {
		return PolicyReceipt{}, err
	}
	accepted := acceptedPolicy{Hash: hash, Receipt: receipt, Cursor: request.ExpectedLedgerCursor, Sequences: map[ledger.StrategyID]uint64{}, ProposalHashes: map[ledger.StrategyID]string{}}
	if len(request.Updates) > 0 {
		accepted.TargetStrategy = request.Updates[0].Strategy
	}
	for _, c := range request.Checkpoints {
		accepted.Sequences[c.Strategy] = c.PlanSequence
		accepted.ProposalHashes[c.Strategy] = c.ProposalHash
	}
	checkpoints := append(policyRecords(request.Checkpoints, accepted, name), records...)
	var prepared PreparedRebalance
	if len(request.Updates) > 0 {
		prepared, err = s.PrepareStrategiesWithCheckpoints(request.Updates, ctx, checkpoints)
	} else {
		err = s.savePolicyCheckpoints(ctx, checkpoints)
	}
	if err != nil {
		return PolicyReceipt{}, err
	}
	if len(request.Updates) > 0 {
		receipt.SendError = s.sendPreparedRebalance(prepared, now, ctx)
	}
	return receipt, nil
}

// normalizePolicyRequest sorts and validates the checkpoints of a request (on its own copy) and their
// ownership of the target updates.
func normalizePolicyRequest(request *PolicyAcceptance) error {
	request.Checkpoints = append([]PolicyCheckpoint(nil), request.Checkpoints...)
	sort.Slice(request.Checkpoints, func(i, j int) bool { return request.Checkpoints[i].Strategy < request.Checkpoints[j].Strategy })
	seen := map[ledger.StrategyID]bool{}
	for n := range request.Checkpoints {
		c := &request.Checkpoints[n]
		if c.Name == "" {
			c.Name = PolicyCheckpointName
		}
		if !ledger.CanonicalID(string(c.Strategy)) || c.Name != PolicyCheckpointName || seen[c.Strategy] || c.ExpectedVersion == ^uint64(0) || len(c.Payload) > MaxPolicyStateBytes || !json.Valid(c.Payload) {
			return errors.New("execution: invalid policy checkpoint")
		}
		seen[c.Strategy] = true
		if c.ProposalHash != "" && !ValidProposalHash(c.ProposalHash) {
			return errors.New("execution: invalid proposal fingerprint")
		}
	}
	for _, update := range request.Updates {
		if !seen[update.Strategy] || update.PlanID != request.ID {
			return errors.New("execution: policy target/checkpoint ownership mismatch")
		}
	}
	return nil
}

// resumeAcceptedRequest answers a repeated acceptance of the same identity: the stored receipt, with the frozen
// plan prepared and sent again when the request has target updates.
func (s *SharedAccount) resumeAcceptedRequest(ctx context.Context, request PolicyAcceptance, now int64, records []store.StrategyCheckpoint, hash, name string, previous []byte) (PolicyReceipt, error) {
	var accepted acceptedPolicy
	if err := json.Unmarshal(previous, &accepted); err != nil {
		return PolicyReceipt{}, err
	}
	if accepted.Hash != hash {
		return PolicyReceipt{}, errors.New("execution: policy acceptance identity reused with different checkpoint or target")
	}
	receipt := accepted.Receipt
	if len(request.Updates) > 0 {
		prepared, err := s.PrepareStrategiesWithCheckpoints(request.Updates, ctx, append(policyRecords(request.Checkpoints, accepted, name), records...))
		if err != nil {
			return receipt, err
		}
		receipt.SendError = s.sendPreparedRebalance(prepared, now, ctx)
	}
	return receipt, nil
}

// checkPolicyEvidence verifies the ledger cursor and every checkpoint's version and plan sequence against the
// stored state and returns the receipt of the new versions.
func (s *SharedAccount) checkPolicyEvidence(ctx context.Context, request PolicyAcceptance) (PolicyReceipt, error) {
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return PolicyReceipt{}, err
	}
	if snapshot.Checkpoint != request.ExpectedLedgerCursor {
		return PolicyReceipt{}, ErrPolicyEvidenceChanged
	}
	receipt := PolicyReceipt{Accepted: true, PlanID: request.ID, Versions: map[ledger.StrategyID]uint64{}}
	for _, c := range request.Checkpoints {
		previous, err := readPolicyState(ctx, s.AccountStore, c.Strategy, c.Name)
		if err != nil {
			return PolicyReceipt{}, err
		}
		if previous.Version != c.ExpectedVersion {
			return PolicyReceipt{}, ErrPolicyEvidenceChanged
		}
		if c.PlanSequence > uint64(^uint64(0)>>1) || c.PlanSequence > 0 && c.PlanSequence <= previous.PlanSequence || previous.PlanSequence > 0 && c.PlanSequence == 0 {
			return PolicyReceipt{}, errors.New("execution: stale policy target sequence")
		}
		receipt.Versions[c.Strategy] = c.ExpectedVersion + 1
	}
	return receipt, nil
}

// savePolicyCheckpoints stores the accepted checkpoints of a state-only transaction atomically.
func (s *SharedAccount) savePolicyCheckpoints(ctx context.Context, checkpoints []store.StrategyCheckpoint) error {
	return s.executorFor(ctx).local(func(ctx context.Context) error {
		return s.AccountStore.Atomically(ctx, func(ctx context.Context) error {
			for _, c := range checkpoints {
				if err := s.AccountStore.SaveAcceptedCheckpoint(ctx, c); err != nil {
					return err
				}
			}
			return nil
		})
	})
}

func policyRecords(checkpoints []PolicyCheckpoint, accepted acceptedPolicy, name string) []store.StrategyCheckpoint {
	records := make([]store.StrategyCheckpoint, 0, len(checkpoints))
	for _, c := range checkpoints {
		body, _ := json.Marshal(PolicyState{Version: c.ExpectedVersion + 1, Payload: c.Payload, LedgerCursor: accepted.Cursor, PlanSequence: c.PlanSequence})
		record := store.StrategyCheckpoint{Strategy: c.Strategy, Name: c.Name, Payload: body}
		receipt, _ := json.Marshal(accepted)
		record.Records = []store.StrategyCheckpoint{{Strategy: c.Strategy, Name: name, Payload: receipt}}
		records = append(records, record)
	}
	return records
}

type PolicyEvidence struct {
	Snapshot       ledger.AccountSnapshot
	State          PolicyState
	FirstFillMS    map[ledger.VirtualLotID]int64
	PendingIntents []ledger.EligibleIntent
	Fills          []PolicyFill
}

type PolicyFill struct {
	Lot           ledger.VirtualLotID
	Instrument    ledger.Instrument
	QuantityDelta int64
	Cursor        uint64
	PlanSequence  uint64
	AtMS          int64
}

type policyFillCache struct {
	cursor     int64
	quantities map[ledger.VirtualLotID]int64
	firstFill  map[ledger.VirtualLotID]int64
}

// PolicyEvidenceContext restores state and derives current-position age from
// immutable fill postings. Increasing a live position does not reset its age;
// a close or reversal starts a new lifecycle. Genesis has unknown age (zero).
func (b *SharedAccountBorrow) PolicyEvidenceContext(callerCtx context.Context, strategy ledger.StrategyID) (PolicyEvidence, error) {
	var result PolicyEvidence
	err := b.Use(func(s *SharedAccount) error {
		ctx, done := JoinedOperationContext(b.Ctx, callerCtx)
		defer done()
		var err error
		result.Snapshot, err = s.AccountStore.Snapshot(ctx)
		if err != nil {
			return err
		}
		result.State, err = readPolicyState(ctx, s.AccountStore, strategy, PolicyCheckpointName)
		if err != nil {
			return err
		}
		firstFill, err := s.policyFirstFills(ctx, strategy)
		if err != nil {
			return err
		}
		result.FirstFillMS = firstFill
		if result.Fills, err = s.policyFills(ctx, strategy, result.State.LedgerCursor); err != nil {
			return err
		}
		result.PendingIntents, err = s.pendingPolicyIntents(ctx, strategy)
		return err
	})
	return result, err
}

// policyFirstFills advances the cached per-strategy lot ages over the ledger events since the cache cursor and
// returns the first-fill time of every live lot.
func (s *SharedAccount) policyFirstFills(ctx context.Context, strategy ledger.StrategyID) (map[ledger.VirtualLotID]int64, error) {
	cache := s.policyEvidenceCache[strategy]
	quantities := maps.Clone(cache.quantities)
	if quantities == nil {
		quantities = map[ledger.VirtualLotID]int64{}
	}
	firstFill := maps.Clone(cache.firstFill)
	if firstFill == nil {
		firstFill = map[ledger.VirtualLotID]int64{}
	}
	cursor := cache.cursor
	for {
		page, err := s.AccountStore.EventsAfter(ctx, cursor, 512)
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			break
		}
		for _, event := range page {
			for _, entry := range event.Ledger {
				if entry.Strategy != strategy || entry.QuantityDelta == 0 {
					continue
				}
				foldLotAge(quantities, firstFill, entry)
			}
		}
		cursor = page[len(page)-1].Checkpoint
	}
	if s.policyEvidenceCache == nil {
		s.policyEvidenceCache = map[ledger.StrategyID]policyFillCache{}
	}
	s.policyEvidenceCache[strategy] = policyFillCache{cursor: cursor, quantities: quantities, firstFill: firstFill}
	return maps.Clone(firstFill), nil
}

// foldLotAge applies one ledger posting to the lot quantity and first-fill maps: a close or reversal starts a
// new lifecycle, a non-fill posting forgets the age.
func foldLotAge(quantities, firstFill map[ledger.VirtualLotID]int64, entry ledger.LedgerEntry) {
	old := quantities[entry.Lot]
	next := old + entry.QuantityDelta
	quantities[entry.Lot] = next
	if entry.Kind != "ExchangeFill" && entry.Kind != "InternalFill" {
		delete(firstFill, entry.Lot)
		return
	}
	if next == 0 {
		delete(firstFill, entry.Lot)
		delete(quantities, entry.Lot)
	} else if old == 0 || old > 0 && next < 0 || old < 0 && next > 0 {
		firstFill[entry.Lot] = entry.AtMS
	}
}

// policyFills lists the strategy's fill postings after the cursor with the plan sequence that placed them.
func (s *SharedAccount) policyFills(ctx context.Context, strategy ledger.StrategyID, from int64) ([]PolicyFill, error) {
	var fills []PolicyFill
	for cursor := from; ; {
		page, err := s.AccountStore.EventsAfter(ctx, cursor, 512)
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			break
		}
		for _, event := range page {
			planID, instrument, ok, err := s.fillEventPlan(ctx, event)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
			seq, err := s.acceptedPlanSequence(ctx, strategy, planID)
			if err != nil {
				return nil, err
			}
			for _, entry := range event.Ledger {
				if entry.Strategy == strategy && entry.QuantityDelta != 0 {
					entrySequence := seq
					plan, err := s.AccountStore.Plan(ctx, planID)
					if err != nil {
						return nil, err
					}
					for _, target := range plan.Targets {
						if target.Strategy == strategy && target.Lot == entry.Lot && target.Instrument == instrument.ID && target.SourceSequence > 0 {
							entrySequence = target.SourceSequence
							break
						}
					}
					fills = append(fills, PolicyFill{Lot: entry.Lot, Instrument: instrument, QuantityDelta: entry.QuantityDelta, Cursor: uint64(event.Checkpoint), PlanSequence: entrySequence, AtMS: entry.AtMS})
				}
			}
		}
		cursor = page[len(page)-1].Checkpoint
	}
	return fills, nil
}

// fillEventPlan resolves the plan and instrument of a fill event; ok is false for any other event kind.
func (s *SharedAccount) fillEventPlan(ctx context.Context, event store.CommittedEvent) (planID string, instrument ledger.Instrument, ok bool, err error) {
	switch event.Kind {
	case "ExchangeFill":
		var fill ledger.FillReport
		if err := json.Unmarshal(event.Payload, &fill); err != nil {
			return "", instrument, false, err
		}
		order, err := s.AccountStore.Order(ctx, fill.OrderID)
		if err != nil {
			return "", instrument, false, err
		}
		return order.Intent.PlanID, order.Intent.Instrument, true, nil
	case "InternalFill":
		var match ledger.InternalMatch
		if err := json.Unmarshal(event.Payload, &match); err != nil {
			return "", instrument, false, err
		}
		return match.PlanID, match.Instrument, true, nil
	}
	return "", instrument, false, nil
}

// acceptedPlanSequence is the plan sequence the strategy's acceptance of the plan recorded (0 when none).
func (s *SharedAccount) acceptedPlanSequence(ctx context.Context, strategy ledger.StrategyID, planID string) (uint64, error) {
	body, err := s.AccountStore.StrategyCheckpoint(ctx, strategy, "policy-acceptance:"+planID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var accepted acceptedPolicy
	if err := json.Unmarshal(body, &accepted); err != nil {
		return 0, err
	}
	return accepted.Sequences[strategy], nil
}

// pendingPolicyIntents lists the strategy's still-open intents of the latest plan.
func (s *SharedAccount) pendingPolicyIntents(ctx context.Context, strategy ledger.StrategyID) ([]ledger.EligibleIntent, error) {
	plan, err := s.AccountStore.LatestPlan(ctx)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var pending []ledger.EligibleIntent
	for _, intent := range plan.Intents {
		if intent.Strategy != strategy {
			continue
		}
		current, err := s.AccountStore.Intent(ctx, intent.ID)
		if err != nil {
			return nil, err
		}
		if current.State != ledger.Filled && current.State != ledger.Canceled && current.State != ledger.Expired {
			pending = append(pending, current)
		}
	}
	return pending, nil
}
