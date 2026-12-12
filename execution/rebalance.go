package execution

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
)

type InstrumentRebalance struct {
	Instrument              Instrument
	Targets                 []ExecutableTarget
	Quote                   VisibleQuote
	IntentConstraints       []EligibleIntent // original contributor conditions/checkpoints, keyed strategy/lot/side/kind
	ConditionalReservations []ConditionalReservation
}
type CombinedRebalance struct {
	PlanID           string
	Sequence         int64
	DecisionMS       int64
	ExpiresMS        int64
	Requests         []InstrumentRebalance
	CarryIntents     []EligibleIntent
	CarryTargets     []ExecutableTarget
	CarryInstruments []Instrument
	Risk             PortfolioRisk
}
type PreparedRebalance struct {
	Plan             Plan
	OrderIDs         []string
	InternalMatchIDs []string
	Coordinations    []Coordination
}

func rebalanceID(parts ...any) string {
	body := make([]byte, 0, 256)
	body = append(body, "banbot-execution-id-v2"...)
	var frame [8]byte
	appendFrame := func(value string) {
		binary.BigEndian.PutUint64(frame[:], uint64(len(value)))
		body = append(body, frame[:]...)
		body = append(body, value...)
	}
	for _, part := range parts {
		value := reflect.ValueOf(part)
		if !value.IsValid() {
			appendFrame("<nil>")
			appendFrame("")
			continue
		}
		appendFrame(value.Type().String())
		if value.Kind() == reflect.String {
			appendFrame(value.String())
		} else {
			appendFrame(fmt.Sprint(part))
		}
	}
	hash := sha256.Sum256(body)
	return hex.EncodeToString(hash[:16])
}

// Only persisted-v1 identity lookup and SDK cumulative duplicate IDs retain
// this encoding. New internal IDs frame each typed component independently.
func legacyRebalanceID(parts ...any) string {
	hash := sha256.Sum256([]byte(fmt.Sprint(parts...)))
	return hex.EncodeToString(hash[:16])
}

// PrepareRebalance is local owner work. It validates complete account targets,
// creates stable virtual intents, crosses opposing eligible deltas at a frozen
// visible midpoint, and persists only the real residual. It never calls an
// adapter. The returned increase orders carry durable decrease dependencies.
func (e *OwnerExecutor) PrepareRebalance(request CombinedRebalance) (PreparedRebalance, error) {
	return e.prepareRebalance(request, nil)
}

// PrepareRebalanceWithCheckpoint commits the strategy definition and accepted
// plan in one local transaction. Rejection rolls both back; network sends follow
// this commit and must retain the checkpoint even when their result is unknown.
func (e *OwnerExecutor) PrepareRebalanceWithCheckpoint(request CombinedRebalance, checkpoint StrategyCheckpoint) (PreparedRebalance, error) {
	return e.prepareRebalance(request, []StrategyCheckpoint{checkpoint})
}

func (e *OwnerExecutor) PrepareRebalanceWithCheckpoints(request CombinedRebalance, checkpoints []StrategyCheckpoint) (PreparedRebalance, error) {
	return e.prepareRebalance(request, checkpoints)
}

func (e *OwnerExecutor) prepareRebalance(request CombinedRebalance, checkpoints []StrategyCheckpoint) (PreparedRebalance, error) {
	var result PreparedRebalance
	err := e.local(func(ctx context.Context) error {
		return e.Store.atomically(ctx, func(ctx context.Context) error {
			// validate
			for _, checkpoint := range checkpoints {
				if err := e.Store.saveAcceptedCheckpoint(ctx, checkpoint); err != nil {
					return err
				}
			}
			requestHash, err := rebalanceRequestHash(request)
			if err != nil {
				return err
			}
			if err := validateRebalance(request); err != nil {
				return err
			}
			if existing, err := e.Store.Plan(ctx, request.PlanID); err == nil {
				if existing.RequestHash != requestHash {
					return errors.New("execution: rebalance identity reused with different request")
				}
				result.Plan = existing
				return e.Store.commit(ctx, func(tx *storeTxn) error {
					ids, err := tx.repo.PlanOrderIDs(request.PlanID)
					if err != nil {
						return err
					}
					result.OrderIDs = append(result.OrderIDs, ids...)
					return nil
				})
			} else if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			// plan (pure)
			facts, err := e.rebalanceFacts(ctx)
			if err != nil {
				return err
			}
			planned, err := planRebalance(request, requestHash, facts)
			if err != nil {
				return err
			}
			// commit
			if err := e.Store.SavePlan(ctx, planned.Plan); err != nil {
				return err
			}
			result.Plan = planned.Plan
			result.Coordinations = planned.Coordinations
			return e.commitRebalance(ctx, request, planned, &result)
		})
	})
	return result, err
}

// rebalanceFacts reads the account state the planner needs: the snapshot (which must hold confirmed exposure),
// the descriptors of the latest plan and the adapter's capabilities.
func (e *OwnerExecutor) rebalanceFacts(ctx context.Context) (rebalanceFacts, error) {
	facts := rebalanceFacts{Key: e.Store.key, PostOnly: e.Adapter.Capabilities().PostOnly,
		ConditionalSupported: func(r ConditionalReservation) error { return NativeConditionalSupport(e.Adapter, r.Condition) }}
	var err error
	if facts.Snapshot, err = e.Store.Snapshot(ctx); err != nil {
		return facts, err
	}
	if _, _, err = confirmedExposure(facts.Snapshot); err != nil {
		return facts, err
	}
	if previous, err := e.Store.LatestPlan(ctx); err == nil {
		facts.PreviousInstruments = previous.Instruments
	} else if !errors.Is(err, sql.ErrNoRows) {
		return facts, err
	}
	return facts, nil
}

// commitRebalance writes the planned internal matches and real orders, per instrument in plan order. The
// open/close split of a reduction reads the account's today / yesterday buckets, so it is resolved here, after
// the matches of the instrument have been applied.
func (e *OwnerExecutor) commitRebalance(ctx context.Context, request CombinedRebalance, planned rebalancePlan, result *PreparedRebalance) error {
	for _, p := range planned.Pending {
		cross, err := planCrossing(p, planned.Plan.ID, request.DecisionMS)
		if err != nil {
			return err
		}
		for _, match := range cross.Matches {
			if _, err := e.Store.ApplyInternalMatch(ctx, match); err != nil {
				return err
			}
			result.InternalMatchIDs = append(result.InternalMatchIDs, match.ID)
		}
		// On markets with open/close flags every venue order carries one; a reduction is split
		// by the rule set over the account's today / yesterday buckets.
		legs, offsets, err := e.Store.offsetLegs(ctx, p.request.Instrument, p.coordination.Legs)
		if err != nil {
			return err
		}
		orders, err := planLegOrders(p, cross.Remaining, legs, offsets, planned.Plan.ID, &planned.FrozenRisk)
		if err != nil {
			return err
		}
		orders = append(orders, planConditionalOrders(p, planned.Plan.ID, &planned.FrozenRisk)...)
		for _, order := range orders {
			if err := e.Store.PrepareOrder(ctx, order, request.DecisionMS); err != nil {
				return err
			}
			result.OrderIDs = append(result.OrderIDs, order.ID)
		}
	}
	return nil
}

// ErrVenueMinimum rejects a plan whose real order would be smaller than the
// venue accepts. It is raised while the plan is prepared, before anything is
// committed, so the rejected command left no trace in the account. It is the
// one rejection a Hub reports to its client as such: a robot that retried the
// same frozen command would be refused forever.
var ErrVenueMinimum = errors.New("execution: coordinated real delta below venue minimum")
