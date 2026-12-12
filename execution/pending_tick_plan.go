package execution

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"
)

// The pure steps of a pending tick (advancePendingDefinitions): selection of the instruments with a current
// quote, reduction-hold bookkeeping, the identity of an autonomous plan and the per-strategy updates. None of
// them touches storage, the adapter or the clock.

// pendingQuoteIDs lists the instruments of the book, sorted and unique.
func pendingQuoteIDs(definitions []PendingDefinition) []string {
	seen := make(map[string]bool, len(definitions))
	ids := make([]string, 0, len(definitions))
	for _, definition := range definitions {
		if !seen[definition.Instrument.ID] {
			seen[definition.Instrument.ID] = true
			ids = append(ids, definition.Instrument.ID)
		}
	}
	sort.Strings(ids)
	return ids
}

// activePendingDefinitions returns the book entries whose instrument has a current quote, with their indices.
func activePendingDefinitions(all []PendingDefinition, quotes map[string]VisibleQuote) ([]int, []PendingDefinition) {
	indices := make([]int, 0, len(all))
	defs := make([]PendingDefinition, 0, len(all))
	for n, definition := range all {
		if _, ok := quotes[definition.Instrument.ID]; ok {
			indices = append(indices, n)
			defs = append(defs, definition)
		}
	}
	return indices, defs
}

// writeBackActive copies the revised active entries over their places in the full book.
func writeBackActive(all []PendingDefinition, indices []int, defs []PendingDefinition) {
	for n, index := range indices {
		all[index] = defs[n]
	}
}

// valuationRequest is the request that makes account risk value every instrument with carried exposure.
func valuationRequest(definitions []PendingDefinition, quotes map[string]VisibleQuote, now, expires int64) CombinedRebalance {
	valuation := CombinedRebalance{DecisionMS: now, ExpiresMS: expires}
	seen := make(map[string]bool)
	for _, definition := range definitions {
		if !seen[definition.Instrument.ID] {
			seen[definition.Instrument.ID] = true
			valuation.Requests = append(valuation.Requests, InstrumentRebalance{Instrument: definition.Instrument, Quote: quotes[definition.Instrument.ID]})
		}
	}
	return valuation
}

// reductionHolds returns the hold counters of the lots and, for an autonomous tick, resets them in the book. A
// reduction hold mark lives for one tick: it only orders a conflict in the tick right after the hold (a retry
// re-marks what is held again).
func reductionHolds(definitions []PendingDefinition, reset bool) map[lotRef]int {
	holds := make(map[lotRef]int)
	for n := range definitions {
		order := &definitions[n].Order
		if order.ReductionHolds != 0 {
			holds[lotRef{order.Strategy, order.Lot}] = order.ReductionHolds
			if reset {
				order.ReductionHolds = 0
			}
		}
	}
	return holds
}

// markHeldReductions applies the outcome of sequenceOpposite to the book: a held reduction counts one more hold,
// an executed one is cleared. It reports whether a definition changed.
func markHeldReductions(definitions []PendingDefinition, holds map[lotRef]int, outcome sequenceOutcome) bool {
	marked := false
	for n := range definitions {
		ref := lotRef{definitions[n].Order.Strategy, definitions[n].Order.Lot}
		for _, h := range outcome.HeldReductions {
			if h == ref {
				definitions[n].Order.ReductionHolds = holds[ref] + 1
				marked = true
			}
		}
		for _, e := range outcome.Executed {
			if e == ref && definitions[n].Order.ReductionHolds != 0 {
				definitions[n].Order.ReductionHolds = 0
				marked = true
			}
		}
	}
	return marked
}

// pendingTickPlanID is the identity of the combined plan: a command plan keeps its own, an autonomous tick is
// identified by its inputs, so a repeated tick over the same state is the same plan.
func pendingTickPlanID(commandPlanID string, now, checkpoint int64, book json.RawMessage, requests []InstrumentRebalance, checkpoints []StrategyCheckpoint) (string, error) {
	if commandPlanID != "" {
		return commandPlanID, nil
	}
	identity, err := json.Marshal(struct {
		Now, Checkpoint int64
		Book            json.RawMessage
		Requests        []InstrumentRebalance
		Checkpoints     []StrategyCheckpoint
	}{now, checkpoint, book, requests, checkpoints})
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("pending-tick-%x", sha256.Sum256(identity)), nil
}

// strategyUpdates splits the instrument requests into one patch rebalance per strategy of the book; a strategy
// without a target in a request does not take part in it.
func strategyUpdates(definitions []PendingDefinition, requests []InstrumentRebalance, planID string, now, expires int64) []StrategyRebalance {
	byStrategy := make(map[StrategyID]*StrategyRebalance)
	for _, definition := range definitions {
		strategy := definition.Order.Strategy
		byStrategy[strategy] = &StrategyRebalance{Strategy: strategy, PlanID: planID, DecisionMS: now, ExpiresMS: expires, Mode: StrategyTargetsPatch}
	}
	for _, request := range requests {
		for strategy, update := range byStrategy {
			input := InstrumentRebalance{Instrument: request.Instrument, Quote: request.Quote}
			for _, target := range request.Targets {
				if target.Strategy == strategy {
					input.Targets = append(input.Targets, target)
				}
			}
			for _, reservation := range request.ConditionalReservations {
				if reservation.Intent.Strategy == strategy {
					input.ConditionalReservations = append(input.ConditionalReservations, reservation)
				}
			}
			for _, constraint := range request.IntentConstraints {
				if constraint.Strategy == strategy {
					input.IntentConstraints = append(input.IntentConstraints, constraint)
				}
			}
			if len(input.Targets) > 0 {
				update.Requests = append(update.Requests, input)
			}
		}
	}
	updates := make([]StrategyRebalance, 0, len(byStrategy))
	for _, update := range byStrategy {
		updates = append(updates, *update)
	}
	return updates
}
