package account

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/internal/botlease"
	"github.com/banbox/banbot/internal/botstatus"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// A lapsed (or superseded) placement lease never ends a strategy exit: stop-loss, take-profit, trailing stop or
// close. An exit that reduces the venue position is sent as usual. One that would need an order the lease
// refuses - netted against another strategy it can raise the venue position - is not planned: its pending
// definition stays as it is, every tick plans it again, and it goes out as soon as the order is allowed (the
// lease is renewed, or the other strategies' positions make it a reduction). While held it is reported as a
// stops_unwatched condition.

// leaseHeldReason is the params reason of the stops_unwatched condition of a held exit.
const leaseHeldReason = "lease_lapsed_exit_held"

// heldExitsError rolls back a preparation whose orders the lease would refuse.
type heldExitsError struct{ lots []LotRef }

func (e *heldExitsError) Error() string {
	return fmt.Sprintf("execution: %d strategy exits are held by the placement lease", len(e.lots))
}

// lapsed reports whether the lease of the process or the one bound for strategy is not valid.
func (e *OwnerExecutor) lapsed(strategy ledger.StrategyID) bool {
	if e.Lease.Check().State != botlease.Valid {
		return true
	}
	g := e.Leases.guard(strategy)
	return g != nil && g.Check().State != botlease.Valid
}

// checkHeldExits reports the exits of the prepared orders that the lease would refuse to send.
func (e *OwnerExecutor) checkHeldExits(ctx context.Context, orderIDs []string) error {
	if !e.holdExits {
		return nil
	}
	var held []LotRef
	for _, id := range orderIDs {
		order, err := e.Store.Order(ctx, id)
		if err != nil {
			return err
		}
		var refused *ledger.RejectedError
		if !errors.As(e.leaseRefusal(order.Intent), &refused) {
			continue
		}
		for _, a := range order.Intent.Allocations {
			if a.Kind == ledger.ExitIntent && e.lapsed(a.Strategy) {
				held = append(held, LotRef{a.Strategy, a.Lot})
			}
		}
	}
	if len(held) == 0 {
		return nil
	}
	return &heldExitsError{held}
}

// hold adds lots to the held set; false when none is new, so that a retry cannot loop.
func (t *pendingTick) hold(lots []LotRef) bool {
	added := false
	for _, ref := range lots {
		if t.held[ref] || !slices.ContainsFunc(t.defs, func(d ledger.PendingDefinition) bool {
			return d.Order.Strategy == ref.Strategy && d.Order.Lot == ref.Lot
		}) {
			continue
		}
		if t.held == nil {
			t.held = map[LotRef]bool{}
		}
		t.held[ref], added = true, true
	}
	return added
}

// holdRequests is requests with the held lots kept at their current position and without their exit intents.
func holdRequests(snapshot ledger.AccountSnapshot, requests []ledger.InstrumentRebalance, held map[LotRef]bool) ([]ledger.InstrumentRebalance, error) {
	lots, _, err := ledger.ConfirmedExposure(snapshot)
	if err != nil {
		return nil, err
	}
	out := slices.Clone(requests)
	for n := range out {
		r := &out[n]
		r.Targets = slices.Clone(r.Targets)
		for i := range r.Targets {
			target := &r.Targets[i]
			if !held[LotRef{target.Strategy, target.Lot}] {
				continue
			}
			target.SignedSteps = 0
			for _, lot := range lots {
				if lot.Strategy == target.Strategy && lot.ID == target.Lot && lot.Instrument.ID == r.Instrument.ID {
					target.SignedSteps = lot.SignedSteps
				}
			}
		}
		r.IntentConstraints = slices.DeleteFunc(slices.Clone(r.IntentConstraints), func(intent ledger.EligibleIntent) bool {
			return intent.Kind == ledger.ExitIntent && held[LotRef{intent.Strategy, intent.Lot}]
		})
	}
	return out, nil
}

// reportHeldExits opens one stops_unwatched condition per instrument with held exits and clears those of the
// instruments of defs (all of them when defs is nil) that have none any more.
func (s *SharedAccount) reportHeldExits(defs []ledger.PendingDefinition, held map[LotRef]bool) {
	byInstrument := map[string][]map[string]any{}
	seen := map[string]bool{}
	for _, d := range defs {
		id := d.Instrument.ID
		seen[id] = true
		if !held[LotRef{d.Order.Strategy, d.Order.Lot}] || d.Order.Exit == nil {
			continue
		}
		row := map[string]any{"strategy": string(d.Order.Strategy), "lot": string(d.Order.Lot), "kind": "exit", "side": "long"}
		if d.Order.Exit.Side == ledger.Buy {
			row["side"] = "short"
		}
		kind := string(d.Order.LastProtection)
		if trigger, armed := d.Order.Protections[kind]; armed && trigger.ID == d.Order.Exit.ID {
			row["kind"] = kind
			if level, ok := d.Order.ProtectionLevels[kind]; ok {
				row["trigger_price"] = level.String()
			}
		}
		byInstrument[id] = append(byInstrument[id], row)
	}
	for id := range s.heldExits {
		if len(byInstrument[id]) == 0 && (defs == nil || seen[id]) {
			delete(s.heldExits, id)
			botstatus.Clear(botstatus.StopsUnwatched, "lease:"+id)
		}
	}
	for id, rows := range byInstrument {
		sort.Slice(rows, func(i, j int) bool { return fmt.Sprint(rows[i]) < fmt.Sprint(rows[j]) })
		kinds := make([]string, len(rows))
		for i, row := range rows {
			kinds[i] = row["kind"].(string)
		}
		message := fmt.Sprintf("%d exit(s) of %s (%s) are held while the placement lease is lapsed: sending them could raise the venue position; they go out when the lease is renewed",
			len(rows), id, strings.Join(kinds, ", "))
		if !s.heldExits[id] {
			log.Error("execution: "+message, zap.String("instrument", id))
			if s.heldExits == nil {
				s.heldExits = map[string]bool{}
			}
			s.heldExits[id] = true
		}
		botstatus.Set(botstatus.StopsUnwatched, "lease:"+id, message, map[string]any{"reason": leaseHeldReason, "instrument": id, "exits": rows[:min(len(rows), 5)], "exit_count": len(rows)})
	}
}
