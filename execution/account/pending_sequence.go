package account

import (
	"sort"

	"github.com/banbox/banbot/execution/ledger"
)

func sideIndex(side ledger.OrderSide) int {
	if side == ledger.Sell {
		return 1
	}
	return 0
}

// lotRef names one economic lot of a strategy.
type LotRef struct {
	Strategy ledger.StrategyID
	Lot      ledger.VirtualLotID
}

// sequenceOutcome reports what sequenceOpposite did. Held lists every lot whose
// target was reset to its projected size; HeldReductions is the subset that
// was reducing (a delayed exit); Executed lists the reducing lots that kept
// their target against a held opposite reduction.
type SequenceOutcome struct {
	Held, HeldReductions, Executed []LotRef
}

// sequenceOppositeLots resolves a same-strategy self-cross by sequencing the
// opposite sides across ticks. See sequenceOpposite; this form never delays a
// reduction (command admission and the entry-only rule).
func SequenceOppositeLots(snapshot ledger.AccountSnapshot, requests []ledger.InstrumentRebalance) ([]ledger.InstrumentRebalance, int) {
	out, outcome := SequenceOpposite(snapshot, requests, false, nil)
	return out, len(outcome.Held)
}

// sequenceOpposite is used only after preparation rejected the combined plan
// with RejectSelfCross, so every plan that was accepted before is untouched.
// Crossing two lots of one strategy is not an option: the internal match
// requires distinct strategies and would realise PnL at the frozen midpoint
// without a fill, and netting both legs into the residual real order would
// leave the crossed quantity without a fill source.
//
// Per instrument and strategy, using the same projected lot sizes and delta
// arithmetic as Coordinate:
//   - a lot whose delta reduces its projected position (including the reducing
//     part of a flip) is never held, so exits and protections are not delayed;
//   - when the reductions all point one way, every lot whose delta is a pure
//     increase on the opposite side is held;
//   - when there is no reduction but increases of both sides, the side of the
//     lowest lot ID is kept and the other side is held;
//   - reductions on both sides cannot be resolved without delaying an exit.
//     Only when reductions is true (the autonomous tick) the side of the
//     highest-priority reducing lot is kept and every lot of the other side is
//     held for this tick. Priority is the number of ticks a lot's reduction was
//     already held (priority(lot), larger first), then the lowest lot ID, so a
//     held exit is executed on the next tick and cannot be starved: a lot that
//     outranks it must already have been held at least as often, executes
//     first, and leaves; new conflicting lots start at priority zero. With
//     reductions false that strategy is left as is (the rejection stands).
//
// Holding sets the lot's target to its projected size and drops its contributor
// constraints: exactly the representation of a lot that is not executable this
// tick (od.Desired and the entry's lifetime in the pending book are not
// touched, so it is re-evaluated at the next tick). A held lot is never
// removed from the request. Returns the adjusted copy and what was held.
type sequenceLotKey struct {
	instrument string
	strategy   ledger.StrategyID
	lot        ledger.VirtualLotID
}

type sequenceCandidate struct {
	index    int
	side     ledger.OrderSide
	reducing bool
	held     int64
}

func SequenceOpposite(snapshot ledger.AccountSnapshot, requests []ledger.InstrumentRebalance, reductions bool, priority func(LotRef) int) ([]ledger.InstrumentRebalance, SequenceOutcome) {
	var outcome SequenceOutcome
	projectedLots, _, err := ledger.ConfirmedExposure(snapshot)
	if err != nil {
		return requests, outcome
	}
	projected := make(map[sequenceLotKey]int64, len(projectedLots))
	for _, lot := range projectedLots {
		projected[sequenceLotKey{lot.Instrument.ID, lot.Strategy, lot.ID}] = lot.SignedSteps
	}
	out := make([]ledger.InstrumentRebalance, len(requests))
	for n, request := range requests {
		out[n] = request
		hold := sequenceHolds(request, sequenceCandidates(request, projected), reductions, priority, &outcome)
		if len(hold) == 0 {
			continue
		}
		applySequenceHolds(&out[n], request, hold, &outcome)
	}
	return out, outcome
}

// sequenceCandidates lists, per strategy, the targets of a request that differ from the projected lot size.
func sequenceCandidates(request ledger.InstrumentRebalance, projected map[sequenceLotKey]int64) map[ledger.StrategyID][]sequenceCandidate {
	byStrategy := make(map[ledger.StrategyID][]sequenceCandidate)
	for index, target := range request.Targets {
		held := projected[sequenceLotKey{request.Instrument.ID, target.Strategy, target.Lot}]
		delta := target.SignedSteps - held
		if delta == 0 {
			continue
		}
		c := sequenceCandidate{index: index, side: ledger.Buy, held: held}
		if delta < 0 {
			c.side = ledger.Sell
		}
		c.reducing = held > 0 && delta < 0 || held < 0 && delta > 0
		byStrategy[target.Strategy] = append(byStrategy[target.Strategy], c)
	}
	return byStrategy
}

// sequenceHolds picks, for every strategy that crosses itself, the side that keeps its target, returns the
// candidates of the other side to hold and records the held/executed reductions in the outcome.
func sequenceHolds(request ledger.InstrumentRebalance, byStrategy map[ledger.StrategyID][]sequenceCandidate, reductions bool, priority func(LotRef) int, outcome *SequenceOutcome) []sequenceCandidate {
	var hold []sequenceCandidate
	for _, list := range byStrategy {
		var reduceSides, allSides [2]bool
		for _, c := range list {
			allSides[sideIndex(c.side)] = true
			if c.reducing {
				reduceSides[sideIndex(c.side)] = true
			}
		}
		bothReduce := reduceSides[0] && reduceSides[1]
		if !allSides[0] || !allSides[1] || bothReduce && !reductions {
			continue
		}
		keep := sequenceKeepSide(request, list, reduceSides, bothReduce, priority)
		for _, c := range list {
			target := request.Targets[c.index]
			switch {
			case c.side != keep && (!c.reducing || bothReduce):
				hold = append(hold, c)
				if c.reducing {
					outcome.HeldReductions = append(outcome.HeldReductions, LotRef{target.Strategy, target.Lot})
				}
			case bothReduce && c.reducing:
				outcome.Executed = append(outcome.Executed, LotRef{target.Strategy, target.Lot})
			}
		}
	}
	return hold
}

// sequenceKeepSide is the side of a self-crossing strategy that keeps its target: the higher-priority (then
// lower lot ID) reduction when both sides reduce, the reducing side when only one does, else the lowest lot.
func sequenceKeepSide(request ledger.InstrumentRebalance, list []sequenceCandidate, reduceSides [2]bool, bothReduce bool, priority func(LotRef) int) ledger.OrderSide {
	switch {
	case bothReduce:
		ref := func(c sequenceCandidate) LotRef {
			return LotRef{request.Targets[c.index].Strategy, request.Targets[c.index].Lot}
		}
		var first *sequenceCandidate
		for i := range list {
			c := &list[i]
			if !c.reducing {
				continue
			}
			if first == nil {
				first = c
				continue
			}
			cp, fp := 0, 0
			if priority != nil {
				cp, fp = priority(ref(*c)), priority(ref(*first))
			}
			if cp > fp || cp == fp && request.Targets[c.index].Lot < request.Targets[first.index].Lot {
				first = c
			}
		}
		return first.side
	case reduceSides[0]:
		return ledger.Buy
	case reduceSides[1]:
		return ledger.Sell
	}
	first := list[0]
	for _, c := range list[1:] {
		if request.Targets[c.index].Lot < request.Targets[first.index].Lot {
			first = c
		}
	}
	return first.side
}

// applySequenceHolds resets the held targets of out to their projected size and drops the contributor
// constraints of the held lots.
func applySequenceHolds(out *ledger.InstrumentRebalance, request ledger.InstrumentRebalance, hold []sequenceCandidate, outcome *SequenceOutcome) {
	sort.Slice(hold, func(i, j int) bool { return hold[i].index < hold[j].index })
	out.Targets = append([]ledger.ExecutableTarget(nil), request.Targets...)
	heldLots := make(map[LotRef]bool)
	for _, c := range hold {
		target := &out.Targets[c.index]
		target.SignedSteps = c.held
		heldLots[LotRef{target.Strategy, target.Lot}] = true
		outcome.Held = append(outcome.Held, LotRef{target.Strategy, target.Lot})
	}
	out.IntentConstraints = nil
	for _, constraint := range request.IntentConstraints {
		if heldLots[LotRef{constraint.Strategy, constraint.Lot}] {
			continue
		}
		out.IntentConstraints = append(out.IntentConstraints, constraint)
	}
}
