package account

import (
	"context"
	"database/sql"
	"errors"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

type PreparedRebalance struct {
	Plan             ledger.Plan
	OrderIDs         []string
	InternalMatchIDs []string
	Coordinations    []ledger.Coordination
	// Gated lists the targets the closed entry gate held back (entry_gate.go); each was reported to its strategy
	// as an entries_closed rejection.
	Gated []GatedTarget
}

// PrepareRebalance is local owner work. It validates complete account targets,
// creates stable virtual intents, crosses opposing eligible deltas at a frozen
// visible midpoint, and persists only the real residual. It never calls an
// adapter. The returned increase orders carry durable decrease dependencies.
func (e *OwnerExecutor) PrepareRebalance(request ledger.CombinedRebalance) (PreparedRebalance, error) {
	return e.prepareRebalance(request, nil)
}

// PrepareRebalanceWithCheckpoint commits the strategy definition and accepted
// plan in one local transaction. Rejection rolls both back; network sends follow
// this commit and must retain the checkpoint even when their result is unknown.
func (e *OwnerExecutor) PrepareRebalanceWithCheckpoint(request ledger.CombinedRebalance, checkpoint store.StrategyCheckpoint) (PreparedRebalance, error) {
	return e.prepareRebalance(request, []store.StrategyCheckpoint{checkpoint})
}

func (e *OwnerExecutor) PrepareRebalanceWithCheckpoints(request ledger.CombinedRebalance, checkpoints []store.StrategyCheckpoint) (PreparedRebalance, error) {
	return e.prepareRebalance(request, checkpoints)
}

func (e *OwnerExecutor) prepareRebalance(request ledger.CombinedRebalance, checkpoints []store.StrategyCheckpoint) (PreparedRebalance, error) {
	var result PreparedRebalance
	err := e.local(func(ctx context.Context) error {
		return e.Store.Atomically(ctx, func(ctx context.Context) error {
			// validate
			for _, checkpoint := range checkpoints {
				if err := e.Store.SaveAcceptedCheckpoint(ctx, checkpoint); err != nil {
					return err
				}
			}
			requestHash, err := ledger.RebalanceRequestHash(request)
			if err != nil {
				return err
			}
			if err := ledger.ValidateRebalance(request); err != nil {
				return err
			}
			if existing, err := e.Store.Plan(ctx, request.PlanID); err == nil {
				if existing.RequestHash != requestHash {
					return errors.New("execution: rebalance identity reused with different request")
				}
				result.Plan = existing
				return e.Store.Commit(ctx, func(tx *store.StoreTxn) error {
					ids, err := tx.Repo.PlanOrderIDs(request.PlanID)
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
			planRequest := request
			if closed, err := e.entryGateClosedNow(ctx, request.DecisionMS); err != nil {
				return err
			} else if closed {
				// reduce-only: no target opens or adds while the entry gate is closed
				var gated []GatedTarget
				if planRequest, gated, err = clampEntries(request, facts.Snapshot); err != nil {
					return err
				}
				if result.Gated, err = e.reportGated(ctx, request.PlanID, request.DecisionMS, gated); err != nil {
					return err
				}
			}
			planned, err := ledger.PlanRebalance(planRequest, requestHash, facts)
			if err != nil {
				return err
			}
			// commit
			if err := e.Store.SavePlan(ctx, planned.Plan); err != nil {
				return err
			}
			result.Plan = planned.Plan
			result.Coordinations = planned.Coordinations
			return e.commitRebalance(ctx, planRequest, planned, &result)
		})
	})
	return result, err
}

// rebalanceFacts reads the account state the planner needs: the snapshot (which must hold confirmed exposure),
// the descriptors of the latest plan and the adapter's capabilities.
func (e *OwnerExecutor) rebalanceFacts(ctx context.Context) (ledger.RebalanceFacts, error) {
	facts := ledger.RebalanceFacts{Key: e.Store.Key, PostOnly: e.Adapter.Capabilities().PostOnly,
		ConditionalSupported: func(r ledger.ConditionalReservation) error {
			return ledger.NativeConditionalSupport(e.Adapter, r.Condition)
		}}
	var err error
	if facts.Snapshot, err = e.Store.Snapshot(ctx); err != nil {
		return facts, err
	}
	if _, _, err = ledger.ConfirmedExposure(facts.Snapshot); err != nil {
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
func (e *OwnerExecutor) commitRebalance(ctx context.Context, request ledger.CombinedRebalance, planned ledger.RebalancePlan, result *PreparedRebalance) error {
	for _, p := range planned.Pending {
		cross, err := ledger.PlanCrossing(p, planned.Plan.ID, request.DecisionMS)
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
		legs, offsets, err := e.Store.OffsetLegs(ctx, p.Request.Instrument, p.Coordination.Legs)
		if err != nil {
			return err
		}
		orders, err := ledger.PlanLegOrders(p, cross.Remaining, legs, offsets, planned.Plan.ID, &planned.FrozenRisk)
		if err != nil {
			return err
		}
		orders = append(orders, ledger.PlanConditionalOrders(p, planned.Plan.ID, &planned.FrozenRisk)...)
		for _, order := range orders {
			if err := e.Store.PrepareOrder(ctx, order, request.DecisionMS); err != nil {
				return err
			}
			result.OrderIDs = append(result.OrderIDs, order.ID)
		}
	}
	return nil
}
