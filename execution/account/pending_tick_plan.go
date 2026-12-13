package account

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)


// The pure steps of a pending tick (advancePendingDefinitions): selection of the instruments with a current
// quote, reduction-hold bookkeeping, the identity of an autonomous plan and the per-strategy updates. None of
// them touches storage, the adapter or the clock.

// pendingQuoteIDs lists the instruments of the book, sorted and unique.
func PendingQuoteIDs(definitions []ledger.PendingDefinition) []string {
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
func ActivePendingDefinitions(all []ledger.PendingDefinition, quotes map[string]ledger.VisibleQuote) ([]int, []ledger.PendingDefinition) {
	indices := make([]int, 0, len(all))
	defs := make([]ledger.PendingDefinition, 0, len(all))
	for n, definition := range all {
		if _, ok := quotes[definition.Instrument.ID]; ok {
			indices = append(indices, n)
			defs = append(defs, definition)
		}
	}
	return indices, defs
}


// writeBackActive copies the revised active entries over their places in the full book.
func WriteBackActive(all []ledger.PendingDefinition, indices []int, defs []ledger.PendingDefinition) {
	for n, index := range indices {
		all[index] = defs[n]
	}
}


// valuationRequest is the request that makes account risk value every instrument with carried exposure.
func ValuationRequest(definitions []ledger.PendingDefinition, quotes map[string]ledger.VisibleQuote, now, expires int64) ledger.CombinedRebalance {
	valuation := ledger.CombinedRebalance{DecisionMS: now, ExpiresMS: expires}
	seen := make(map[string]bool)
	for _, definition := range definitions {
		if !seen[definition.Instrument.ID] {
			seen[definition.Instrument.ID] = true
			valuation.Requests = append(valuation.Requests, ledger.InstrumentRebalance{Instrument: definition.Instrument, Quote: quotes[definition.Instrument.ID]})
		}
	}
	return valuation
}


// reductionHolds returns the hold counters of the lots and, for an autonomous tick, resets them in the book. A
// reduction hold mark lives for one tick: it only orders a conflict in the tick right after the hold (a retry
// re-marks what is held again).
func ReductionHolds(definitions []ledger.PendingDefinition, reset bool) map[LotRef]int {
	holds := make(map[LotRef]int)
	for n := range definitions {
		order := &definitions[n].Order
		if order.ReductionHolds != 0 {
			holds[LotRef{order.Strategy, order.Lot}] = order.ReductionHolds
			if reset {
				order.ReductionHolds = 0
			}
		}
	}
	return holds
}


// markHeldReductions applies the outcome of sequenceOpposite to the book: a held reduction counts one more hold,
// an executed one is cleared. It reports whether a definition changed.
func MarkHeldReductions(definitions []ledger.PendingDefinition, holds map[LotRef]int, outcome SequenceOutcome) bool {
	marked := false
	for n := range definitions {
		ref := LotRef{definitions[n].Order.Strategy, definitions[n].Order.Lot}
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
func PendingTickPlanID(commandPlanID string, now, checkpoint int64, book json.RawMessage, requests []ledger.InstrumentRebalance, checkpoints []store.StrategyCheckpoint) (string, error) {
	if commandPlanID != "" {
		return commandPlanID, nil
	}
	identity, err := json.Marshal(struct {
		Now, Checkpoint int64
		Book            json.RawMessage
		Requests        []ledger.InstrumentRebalance
		Checkpoints     []store.StrategyCheckpoint
	}{now, checkpoint, book, requests, checkpoints})
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("pending-tick-%x", sha256.Sum256(identity)), nil
}


// strategyUpdates splits the instrument requests into one patch rebalance per strategy of the book; a strategy
// without a target in a request does not take part in it.
func StrategyUpdates(definitions []ledger.PendingDefinition, requests []ledger.InstrumentRebalance, planID string, now, expires int64) []StrategyRebalance {
	byStrategy := make(map[ledger.StrategyID]*StrategyRebalance)
	for _, definition := range definitions {
		strategy := definition.Order.Strategy
		byStrategy[strategy] = &StrategyRebalance{Strategy: strategy, PlanID: planID, DecisionMS: now, ExpiresMS: expires, Mode: StrategyTargetsPatch}
	}
	for _, request := range requests {
		for strategy, update := range byStrategy {
			input := ledger.InstrumentRebalance{Instrument: request.Instrument, Quote: request.Quote}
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
