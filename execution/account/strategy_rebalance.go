package account

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

type TargetUpdateMode string

const (
	StrategyTargetsFull  TargetUpdateMode = "full"
	StrategyTargetsPatch TargetUpdateMode = "patch"
)

// StrategyRebalance contains only one strategy's targets. Full clears omitted
// lots of that strategy; Patch changes the supplied lots. The account owner
// carries every other strategy and resolves quotes for omitted Full exits.
type StrategyRebalance struct {
	Strategy ledger.StrategyID
	PlanID   string
	// Epoch fences replaced writers; Sequence preserves the writer's original
	// command order independently of account plan acceptance order.
	StrategyEpoch         uint64          `json:",omitempty"`
	StrategySequence      uint64          `json:",omitempty"`
	ExpectedRevision      *uint64         `json:",omitempty"`
	ProposalHash          string          `json:",omitempty"`
	ProposalState         json.RawMessage `json:",omitempty"`
	DecisionMS, ExpiresMS int64
	Mode                  TargetUpdateMode
	Requests              []ledger.InstrumentRebalance
}

type strategyRevision struct {
	Hash  string
	Empty bool
}

func (b *SharedAccountBorrow) PrepareStrategy(request StrategyRebalance) (PreparedRebalance, error) {
	return b.PrepareStrategyContext(b.Ctx, request)
}

func (b *SharedAccountBorrow) PrepareStrategyContext(callerCtx context.Context, request StrategyRebalance) (PreparedRebalance, error) {
	var result PreparedRebalance
	err := b.Use(func(s *SharedAccount) error {
		ctx, done := JoinedOperationContext(b.Ctx, callerCtx)
		defer done()
		var err error
		result, err = s.prepareStrategy(request, ctx)
		return err
	})
	return result, err
}

func (b *SharedAccountBorrow) RebalanceStrategy(request StrategyRebalance, nowMS int64) error {
	return b.RebalanceStrategyContext(b.Ctx, request, nowMS)
}

func (b *SharedAccountBorrow) RebalanceStrategyContext(callerCtx context.Context, request StrategyRebalance, nowMS int64) error {
	return b.Use(func(s *SharedAccount) error {
		ctx, done := JoinedOperationContext(b.Ctx, callerCtx)
		defer done()
		prepared, err := s.prepareStrategy(request, ctx)
		if err != nil {
			return err
		}
		return s.sendPreparedRebalance(prepared, nowMS, ctx)
	})
}

func (s *SharedAccount) prepareStrategy(request StrategyRebalance, ctx context.Context) (PreparedRebalance, error) {
	return s.PrepareStrategiesWithCheckpoint([]StrategyRebalance{request}, ctx, nil)
}

// PrepareStrategiesWithCheckpoint accepts only caller-owned strategy revisions.
// The owner merges other strategies and commits all definitions and acceptance
// events with the frozen account plan. Call it within WithState.
func (s *SharedAccount) PrepareStrategiesWithCheckpoint(updates []StrategyRebalance, ctx context.Context, checkpoint *store.StrategyCheckpoint) (PreparedRebalance, error) {
	var checkpoints []store.StrategyCheckpoint
	if checkpoint != nil {
		checkpoints = append(checkpoints, *checkpoint)
	}
	return s.PrepareStrategiesWithCheckpoints(updates, ctx, checkpoints)
}

// PrepareStrategiesWithCheckpoints freezes every strategy checkpoint in one
// account transaction. Checkpoint contents participate in retry identity.
func (s *SharedAccount) PrepareStrategiesWithCheckpoints(updates []StrategyRebalance, ctx context.Context, policyCheckpoints []store.StrategyCheckpoint) (PreparedRebalance, error) {
	return s.prepareStrategies(updates, ctx, policyCheckpoints, false)
}

// PrepareTickStrategies is PrepareStrategiesWithCheckpoints for an autonomous pending tick. Its plan identity
// is derived from the tick's inputs, so no one replays or resumes it: when the tick decides nothing new (the
// plan would equal the latest one, see OwnerExecutor.PrepareUnlessUnchanged) it stores no plan and no
// per-plan identity record, only the state records that really changed, and returns Unchanged.
func (s *SharedAccount) PrepareTickStrategies(updates []StrategyRebalance, ctx context.Context, policyCheckpoints []store.StrategyCheckpoint) (PreparedRebalance, error) {
	return s.prepareStrategies(updates, ctx, policyCheckpoints, true)
}

func (s *SharedAccount) prepareStrategies(updates []StrategyRebalance, ctx context.Context, policyCheckpoints []store.StrategyCheckpoint, tick bool) (PreparedRebalance, error) {
	if !s.Ready {
		return PreparedRebalance{}, errors.New("execution: shared account is not reconciled")
	}
	if len(updates) == 0 {
		return PreparedRebalance{}, errors.New("execution: strategy target batch is empty")
	}
	updates, owned, err := s.normalizeStrategyUpdates(ctx, updates)
	if err != nil {
		return PreparedRebalance{}, err
	}
	request := updates[0]
	for _, checkpoint := range policyCheckpoints {
		for _, event := range checkpoint.Events {
			if owned[event.Strategy] == "" {
				return PreparedRebalance{}, errors.New("execution: acceptance event does not own strategy")
			}
		}
	}
	body, err := ledger.Payload(updates)
	if len(policyCheckpoints) > 0 {
		body, err = ledger.Payload(struct {
			Updates     []StrategyRebalance
			Checkpoints []store.StrategyCheckpoint
		}{updates, policyCheckpoints})
	}
	if err != nil {
		return PreparedRebalance{}, err
	}
	hash := sha256.Sum256([]byte(body))
	revision := strategyRevision{Hash: hex.EncodeToString(hash[:])}
	name := "target-revision:" + request.PlanID
	if previous, err := s.AccountStore.StrategyCheckpoint(ctx, request.Strategy, name); err == nil {
		return s.replayStrategyRevision(ctx, request.PlanID, revision, previous)
	} else if !errors.Is(err, sql.ErrNoRows) {
		return PreparedRebalance{}, err
	}
	ordering, err := s.StrategyOrderingCheckpoints(ctx, updates)
	if err != nil {
		return PreparedRebalance{}, err
	}
	if len(s.Markets) == 0 {
		return PreparedRebalance{}, errors.New("execution: strategy targets require registered account policy and quotes")
	}
	// Include factor revisions in the same reservation revocation gate as
	// pending orders. Do this before projecting acknowledged allocations.
	if err := s.revokeConditionalReservations(ctx, updates); err != nil {
		return PreparedRebalance{}, err
	}
	revoked, pendingCheckpoint, err := s.revokeConflictingReservations(ctx, updates)
	if err != nil {
		return PreparedRebalance{}, err
	}
	if pendingCheckpoint != nil {
		hasPendingCheckpoint := false
		for _, checkpoint := range policyCheckpoints {
			if checkpoint.Strategy == store.PendingBookStrategy && checkpoint.Name == store.PendingBookName {
				hasPendingCheckpoint = true
			}
		}
		if !hasPendingCheckpoint {
			policyCheckpoints = append(policyCheckpoints, *pendingCheckpoint)
		}
	}
	updates, policyCheckpoints, err = s.MergeNativePreflightState(ctx, updates, policyCheckpoints)
	if err != nil {
		return PreparedRebalance{}, err
	}
	targets, err := s.strategyTargetBook(ctx, revoked)
	if err != nil {
		return PreparedRebalance{}, err
	}
	requests, err := mergeStrategyRequests(updates)
	if err != nil {
		return PreparedRebalance{}, err
	}
	if err := s.zeroOmittedFullTargets(ctx, targets, requests, owned, request.DecisionMS); err != nil {
		return PreparedRebalance{}, err
	}
	combined := combineStrategyTargets(request, targets, requests)
	revision.Empty = len(combined.Requests) == 0
	data, _ := json.Marshal(revision)
	var checkpoints []store.StrategyCheckpoint
	checkpoints = append(checkpoints, policyCheckpoints...)
	checkpoints = append(checkpoints, ordering...)
	for _, update := range updates {
		checkpoints = append(checkpoints, store.StrategyCheckpoint{Strategy: update.Strategy, Name: name, Payload: data, PlanScoped: true})
	}
	if revision.Empty {
		if tick {
			checkpoints = withoutPlanScoped(checkpoints)
		}
		return PreparedRebalance{}, s.savePolicyCheckpoints(ctx, checkpoints)
	}
	if tick {
		return s.prepareRebalanceUnlessUnchanged(combined, ctx, checkpoints)
	}
	return s.prepareRebalanceWithCheckpoints(combined, ctx, checkpoints)
}

// withoutPlanScoped drops the records that only exist with a stored plan.
func withoutPlanScoped(checkpoints []store.StrategyCheckpoint) []store.StrategyCheckpoint {
	kept := make([]store.StrategyCheckpoint, 0, len(checkpoints))
	for _, c := range checkpoints {
		if !c.PlanScoped {
			kept = append(kept, c)
		}
	}
	return kept
}

// normalizeStrategyUpdates sorts a copy of the batch, defaults and validates every revision, requires one plan
// and decision clock for the batch and the contributor declaration of every instrument; it returns the owned
// strategies with their update mode.
func (s *SharedAccount) normalizeStrategyUpdates(ctx context.Context, updates []StrategyRebalance) ([]StrategyRebalance, map[ledger.StrategyID]TargetUpdateMode, error) {
	updates = append([]StrategyRebalance(nil), updates...)
	sort.Slice(updates, func(i, j int) bool { return updates[i].Strategy < updates[j].Strategy })
	owned := make(map[ledger.StrategyID]TargetUpdateMode)
	for n := range updates {
		r := &updates[n]
		if r.Mode == "" {
			r.Mode = StrategyTargetsFull
		}
		if !ledger.CanonicalID(string(r.Strategy)) || !ledger.CanonicalID(r.PlanID) || r.DecisionMS < 0 || r.ExpiresMS <= r.DecisionMS || r.Mode != StrategyTargetsFull && r.Mode != StrategyTargetsPatch || owned[r.Strategy] != "" {
			return nil, nil, errors.New("execution: invalid strategy target revision")
		}
		if r.PlanID != updates[0].PlanID || r.DecisionMS != updates[0].DecisionMS || r.ExpiresMS != updates[0].ExpiresMS {
			return nil, nil, errors.New("execution: strategy batch requires one plan and decision clock")
		}
		owned[r.Strategy] = r.Mode
		var instruments []string
		for _, input := range r.Requests {
			instruments = append(instruments, input.Instrument.ID)
		}
		if err := s.ValidateContributorInstruments(ctx, r.Strategy, instruments); err != nil {
			return nil, nil, err
		}
	}
	return updates, owned, nil
}

// replayStrategyRevision answers a repeated revision identity: the frozen plan when the stored revision has
// the same content, an error when the identity was reused for another one.
func (s *SharedAccount) replayStrategyRevision(ctx context.Context, planID string, revision strategyRevision, previous []byte) (PreparedRebalance, error) {
	var accepted strategyRevision
	if err := json.Unmarshal(previous, &accepted); err != nil {
		return PreparedRebalance{}, err
	}
	if accepted.Hash != revision.Hash {
		return PreparedRebalance{}, errors.New("execution: strategy revision identity reused")
	}
	if accepted.Empty {
		return PreparedRebalance{}, nil
	}
	return s.restorePreparedRebalance(ctx, planID)
}

type strategyTargetKey struct {
	instrument string
	strategy   ledger.StrategyID
	lot        ledger.VirtualLotID
}

// strategyTargetBook collects the account's current absolute target per lot: confirmed holdings, then the
// retained targets of the latest plan, then the targets revoked by this batch.
func (s *SharedAccount) strategyTargetBook(ctx context.Context, revoked []ledger.ExecutableTarget) (map[strategyTargetKey]ledger.ExecutableTarget, error) {
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	projected, _, err := ledger.ConfirmedExposure(snapshot)
	if err != nil {
		return nil, err
	}
	targets := make(map[strategyTargetKey]ledger.ExecutableTarget)
	for _, lot := range projected {
		key := strategyTargetKey{lot.Instrument.ID, lot.Strategy, lot.ID}
		targets[key] = ledger.ExecutableTarget{Instrument: key.instrument, Strategy: key.strategy, Lot: key.lot, SignedSteps: lot.SignedSteps}
	}
	latest, err := s.AccountStore.LatestPlan(ctx)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	latest.Targets, err = s.RetainedPlanTargets(ctx, latest, snapshot)
	if err != nil {
		return nil, err
	}
	for _, target := range latest.Targets {
		targets[strategyTargetKey{target.Instrument, target.Strategy, target.Lot}] = target
	}
	for _, target := range revoked {
		targets[strategyTargetKey{target.Instrument, target.Strategy, target.Lot}] = target
	}
	return targets, nil
}

// mergeStrategyRequests validates every strategy's per-instrument request and merges the requests of one
// instrument across the batch (descriptor and quote must agree).
func mergeStrategyRequests(updates []StrategyRebalance) (map[string]ledger.InstrumentRebalance, error) {
	requests := make(map[string]ledger.InstrumentRebalance)
	for _, update := range updates {
		seenInstruments := make(map[string]bool)
		for _, input := range update.Requests {
			if err := validateStrategyInput(update, input, seenInstruments); err != nil {
				return nil, err
			}
			if update.Mode == StrategyTargetsPatch && len(input.Targets) == 0 {
				continue
			}
			if prior, ok := requests[input.Instrument.ID]; ok {
				descriptor, _ := ledger.Payload(prior.Instrument)
				incoming, _ := ledger.Payload(input.Instrument)
				quote, _ := ledger.Payload(prior.Quote)
				incomingQuote, _ := ledger.Payload(input.Quote)
				if descriptor != incoming || quote != incomingQuote {
					return nil, errors.New("execution: strategy batch has inconsistent instrument or quote")
				}
				prior.Targets = append(prior.Targets, input.Targets...)
				prior.IntentConstraints = append(prior.IntentConstraints, input.IntentConstraints...)
				prior.ConditionalReservations = append(prior.ConditionalReservations, input.ConditionalReservations...)
				requests[input.Instrument.ID] = prior
			} else {
				input.Targets = append([]ledger.ExecutableTarget(nil), input.Targets...)
				input.IntentConstraints = append([]ledger.EligibleIntent(nil), input.IntentConstraints...)
				input.ConditionalReservations = append([]ledger.ConditionalReservation(nil), input.ConditionalReservations...)
				requests[input.Instrument.ID] = input
			}
		}
	}
	return requests, nil
}

// validateStrategyInput checks one instrument request of a strategy: a valid, unique instrument and only the
// strategy's own targets, contributor conditions and conditional reservations.
func validateStrategyInput(update StrategyRebalance, input ledger.InstrumentRebalance, seenInstruments map[string]bool) error {
	if err := input.Instrument.Validate(); err != nil {
		return err
	}
	if seenInstruments[input.Instrument.ID] {
		return errors.New("execution: duplicate strategy instrument")
	}
	seenInstruments[input.Instrument.ID] = true
	seen := make(map[ledger.VirtualLotID]bool)
	for _, target := range input.Targets {
		if target.Strategy != update.Strategy || !ledger.CanonicalID(string(target.Lot)) || target.Instrument != "" && target.Instrument != input.Instrument.ID || seen[target.Lot] {
			return errors.New("execution: foreign or duplicate strategy target")
		}
		seen[target.Lot] = true
	}
	for _, constraint := range input.IntentConstraints {
		if constraint.Strategy != update.Strategy {
			return errors.New("execution: foreign strategy contributor condition")
		}
	}
	for _, reservation := range input.ConditionalReservations {
		if reservation.Intent.Strategy != update.Strategy {
			return errors.New("execution: foreign strategy conditional reservation")
		}
	}
	return nil
}

// zeroOmittedFullTargets zeroes the targets of strategies that replace their whole book and reads the exit
// quote of every instrument such a strategy omitted from the batch.
func (s *SharedAccount) zeroOmittedFullTargets(ctx context.Context, targets map[strategyTargetKey]ledger.ExecutableTarget, requests map[string]ledger.InstrumentRebalance, owned map[ledger.StrategyID]TargetUpdateMode, decisionMS int64) error {
	for key, target := range targets {
		if owned[key.strategy] != StrategyTargetsFull {
			continue
		}
		target.SignedSteps = 0
		targets[key] = target
		if _, present := requests[key.instrument]; !present {
			market, present := s.Markets[key.instrument]
			if !present {
				return fmt.Errorf("execution: omitted strategy exit quote missing: %s", key.instrument)
			}
			quote, err := s.ReadQuote(ctx, key.instrument, decisionMS)
			if err != nil {
				return err
			}
			requests[key.instrument] = ledger.InstrumentRebalance{Instrument: market.Instrument, Quote: quote}
		}
	}
	return nil
}

// combineStrategyTargets assembles the combined rebalance: the batch's own targets override the book, and
// every instrument's targets are listed in strategy/lot order, instruments sorted by ID.
func combineStrategyTargets(request StrategyRebalance, targets map[strategyTargetKey]ledger.ExecutableTarget, requests map[string]ledger.InstrumentRebalance) ledger.CombinedRebalance {
	for id, input := range requests {
		for _, target := range input.Targets {
			target.Instrument = id
			targets[strategyTargetKey{id, target.Strategy, target.Lot}] = target
		}
		input.Targets = nil
		requests[id] = input
	}
	for key, target := range targets {
		if input, present := requests[key.instrument]; present {
			input.Targets = append(input.Targets, target)
			requests[key.instrument] = input
		}
	}
	combined := ledger.CombinedRebalance{PlanID: request.PlanID, DecisionMS: request.DecisionMS, ExpiresMS: request.ExpiresMS}
	ids := make([]string, 0, len(requests))
	for id := range requests {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		input := requests[id]
		sort.Slice(input.Targets, func(i, j int) bool {
			if input.Targets[i].Strategy != input.Targets[j].Strategy {
				return input.Targets[i].Strategy < input.Targets[j].Strategy
			}
			return input.Targets[i].Lot < input.Targets[j].Lot
		})
		combined.Requests = append(combined.Requests, input)
	}
	return combined
}

func (s *SharedAccount) restorePreparedRebalance(ctx context.Context, planID string) (PreparedRebalance, error) {
	var result PreparedRebalance
	var err error
	result.Plan, err = s.AccountStore.Plan(ctx, planID)
	if err != nil {
		return result, err
	}
	err = s.AccountStore.Commit(ctx, func(tx *store.StoreTxn) error {
		ids, err := tx.Repo.PlanOrderIDs(planID)
		if err != nil {
			return err
		}
		result.OrderIDs = append(result.OrderIDs, ids...)
		return nil
	})
	return result, err
}

// Retire inherited zero declarations only after all corresponding execution
// state settles. Newly supplied targets and immutable old plans stay intact.
func (s *SharedAccount) RetainedPlanTargets(ctx context.Context, plan ledger.Plan, snapshot ledger.AccountSnapshot) ([]ledger.ExecutableTarget, error) {
	// a split or rights issue since the plan was made changed the unit of its targets
	restated, err := s.AccountStore.RestatedTargets(ctx, plan)
	if err != nil {
		return nil, err
	}
	plan.Targets = restated
	settled := make(map[string]bool)
	for _, instrument := range plan.Instruments {
		{
			done, err := s.AccountStore.PositionSettled(ctx, instrument)
			if err != nil {
				return nil, err
			}
			settled[instrument.ID] = done
		}
	}
	filtered := make([]ledger.ExecutableTarget, 0, len(plan.Targets))
	for _, target := range plan.Targets {
		if !settled[target.Instrument] {
			filtered = append(filtered, target)
		}
	}
	plan.Targets = filtered
	type key struct {
		instrument string
		strategy   ledger.StrategyID
		lot        ledger.VirtualLotID
	}
	zero := make(map[key]bool)
	for _, target := range plan.Targets {
		if target.SignedSteps == 0 {
			zero[key{target.Instrument, target.Strategy, target.Lot}] = true
		}
	}
	if len(zero) == 0 {
		return s.NativeFillTargets(ctx, plan, plan.Targets)
	}
	active := make(map[key]bool)
	for _, lot := range snapshot.Lots {
		if lot.SignedSteps != 0 {
			active[key{lot.Instrument.ID, lot.Strategy, lot.ID}] = true
		}
	}
	for _, order := range snapshot.Orders {
		for _, allocation := range order.Intent.Allocations {
			if allocation.Steps > order.AllocationFilled[allocation.ID] {
				active[key{order.Intent.Instrument.ID, allocation.Strategy, allocation.Lot}] = true
			}
		}
	}
	for _, intent := range plan.Intents {
		k := key{intent.Instrument, intent.Strategy, intent.Lot}
		if !zero[k] || active[k] {
			continue
		}
		current, err := s.AccountStore.Intent(ctx, intent.ID)
		if err != nil {
			return nil, err
		}
		if current.State != ledger.Filled && current.State != ledger.Canceled && current.State != ledger.Expired {
			active[key{current.Instrument, current.Strategy, current.Lot}] = true
		}
	}
	targets := make([]ledger.ExecutableTarget, 0, len(plan.Targets))
	for _, target := range plan.Targets {
		if target.SignedSteps != 0 || active[key{target.Instrument, target.Strategy, target.Lot}] {
			targets = append(targets, target)
		}
	}
	return s.NativeFillTargets(ctx, plan, targets)
}

// Revocation can settle native fills after the caller constructed its pending
// checkpoint. Preserve those economic changes without changing retry identity.
func (s *SharedAccount) MergeNativePreflightState(ctx context.Context, updates []StrategyRebalance, checkpoints []store.StrategyCheckpoint) ([]StrategyRebalance, []store.StrategyCheckpoint, error) {
	book, err := s.AccountStore.LoadPendingBook(ctx)
	if err != nil {
		return nil, nil, err
	}
	current := make(map[string]ledger.PendingDefinition, len(book))
	for _, definition := range book {
		current[pendingIdentity(definition.Order.Strategy, definition.Order.Lot)] = definition
	}
	changed := make(map[string]ledger.PendingDefinition)
	checkpoints = append([]store.StrategyCheckpoint(nil), checkpoints...)
	for n := range checkpoints {
		checkpoint := &checkpoints[n]
		if checkpoint.Strategy != store.PendingBookStrategy || checkpoint.Name != store.PendingBookName {
			continue
		}
		var incoming []ledger.PendingDefinition
		if err := json.Unmarshal(checkpoint.Payload, &incoming); err != nil {
			return nil, nil, err
		}
		for i := range incoming {
			definition := &incoming[i]
			key := pendingIdentity(definition.Order.Strategy, definition.Order.Lot)
			latest, exists := current[key]
			if !exists || latest.Order.LastNativeFill == "" || latest.Order.LastNativeFill == definition.Order.LastNativeFill {
				continue
			}
			if latest.Order.Entry.ID != definition.Order.Entry.ID || latest.Instrument.ID != definition.Instrument.ID {
				return nil, nil, errors.New("execution: stale pending checkpoint replaces a native-filled lot")
			}
			exit := definition.Order.Exit
			var localTrigger ledger.EligibleIntent
			var localKind string
			var localDone bool
			if exit != nil {
				for kind, trigger := range definition.Order.Protections {
					if trigger.ID == exit.ID && trigger.Triggered {
						localTrigger, localKind, localDone = trigger, kind, definition.Order.ProtectionDone[kind]
					}
				}
			}
			copyNativeFill(&definition.Order, latest.Order)
			if exit != nil && exit.State != ledger.Filled && exit.State != ledger.Canceled && exit.State != ledger.Expired && localKind != "" {
				definition.Order.Protections[localKind] = localTrigger
				definition.Order.ProtectionDone[localKind] = localDone
			}
			changed[key] = *definition
		}
		merged, err := store.PendingBookCheckpoint(incoming)
		if err != nil {
			return nil, nil, err
		}
		checkpoint.Payload = merged.Payload
	}
	if len(changed) == 0 {
		return updates, checkpoints, nil
	}
	updates = append([]StrategyRebalance(nil), updates...)
	for n := range updates {
		updates[n].Requests = append([]ledger.InstrumentRebalance(nil), updates[n].Requests...)
		for i := range updates[n].Requests {
			request := &updates[n].Requests[i]
			request.Targets = append([]ledger.ExecutableTarget(nil), request.Targets...)
			for j := range request.Targets {
				target := &request.Targets[j]
				if latest, exists := changed[pendingIdentity(target.Strategy, target.Lot)]; exists && latest.Instrument.ID == request.Instrument.ID {
					target.SignedSteps = latest.Order.Desired
				}
			}
			reservations := make([]ledger.ConditionalReservation, 0, len(request.ConditionalReservations))
			for _, reservation := range request.ConditionalReservations {
				if _, stale := changed[pendingIdentity(reservation.Intent.Strategy, reservation.Intent.Lot)]; !stale {
					reservations = append(reservations, reservation)
				}
			}
			request.ConditionalReservations = reservations
		}
	}
	return updates, checkpoints, nil
}
