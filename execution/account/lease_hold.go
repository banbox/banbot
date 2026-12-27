package account

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/internal/botlease"
	"github.com/banbox/banbot/internal/botstatus"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// A lapsed (or superseded) placement lease never ends a strategy exit: stop-loss, take-profit, trailing stop or
// close. An exit is split at the venue position: what only reduces it is sent at once, what would need an order
// the lease refuses - netted against another strategy it can raise the venue position - is not planned. Its
// pending definition stays as it is, every tick plans it again, and it goes out as soon as the order is allowed
// (the lease is renewed, or the other strategies' positions make it a reduction). While held it is reported as a
// stops_unwatched condition.
//
// Independently of the lease, an exit quantity whose real order would be below the venue's minimum is held the
// same way (reason exit_below_venue_minimum) instead of refusing the whole plan: the reducing part still goes out,
// and the remainder is planned again every tick, so it goes once the price, another exit or another strategy's
// position makes it sendable.
//
// A held protection is not fired late: once its strategy's lease is valid again it goes out only if the price is
// still beyond the trigger; otherwise it is armed again and the window in which it was crossed is reported.

// leaseHeldReason is the params reason of the stops_unwatched condition of a held exit, leaseRearmedReason of
// one armed again because the price came back before it could be sent.
const (
	leaseHeldReason    = "lease_lapsed_exit_held"
	leaseRearmedReason = "lease_lapsed_stop_rearmed"
	belowMinimumReason = "exit_below_venue_minimum"
)

// heldQty is the part of a lot's exit the lease holds back.
type heldQty struct {
	side         ledger.OrderSide
	steps        int64
	belowMinimum bool
}

// heldExitsError rolls back a preparation whose orders the lease would refuse.
type heldExitsError struct{ lots map[LotRef]heldQty }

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

// holdExitsKey marks the context of a pending tick's preparation: it is rolled back when the lease would refuse an
// order carrying strategy exits. It travels with the call, so that the report worker's executor never reads it.
type holdExitsKey struct{}

// checkHeldExits reports the exit quantities of the prepared orders that the lease would refuse to send.
func (e *OwnerExecutor) checkHeldExits(ctx context.Context, orderIDs []string) error {
	if e.Context == nil || e.Context.Value(holdExitsKey{}) == nil {
		return nil
	}
	held := map[LotRef]heldQty{}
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
				ref := LotRef{a.Strategy, a.Lot}
				held[ref] = heldQty{side: a.Side, steps: held[ref].steps + a.Steps}
			}
		}
	}
	if len(held) == 0 {
		return nil
	}
	return &heldExitsError{held}
}

// hold adds the quantities to the held ones; false when nothing was added, so that a retry cannot loop.
func (t *pendingTick) hold(lots map[LotRef]heldQty) bool {
	added := false
	for ref, more := range lots {
		if more.steps <= 0 || !slices.ContainsFunc(t.defs, func(d ledger.PendingDefinition) bool {
			return d.Order.Strategy == ref.Strategy && d.Order.Lot == ref.Lot
		}) {
			continue
		}
		if t.held == nil {
			t.held = map[LotRef]heldQty{}
		}
		t.held[ref], added = heldQty{more.side, t.held[ref].steps + more.steps, more.belowMinimum || t.held[ref].belowMinimum}, true
	}
	return added
}

// belowMinimum picks the exit quantities to hold so that the plan no longer has the too-small leg of small: as much
// of the exits on its side as the leg has. For an increasing remainder that leaves the reducing leg to be sent; what
// still nets between strategies stays netted; a reducing leg that stays too small is held down to nothing by the
// next attempts. nil leaves the refusal as it is: the leg holds more than exits, or, for a
// command, nothing would be sent and the caller is told.
func (t *pendingTick) belowMinimum(requests []ledger.InstrumentRebalance, small *ledger.VenueMinimumError) map[LotRef]heldQty {
	if t.commandPlanID != "" && (small.ReduceOnly || small.Reducing == 0) {
		return nil
	}
	exits := map[LotRef]bool{}
	for _, d := range t.defs {
		if d.Instrument.ID == small.Instrument && d.Order.Exit != nil {
			exits[LotRef{d.Order.Strategy, d.Order.Lot}] = true
		}
	}
	out := map[LotRef]heldQty{}
	left := small.Steps
	for _, r := range requests {
		if r.Instrument.ID != small.Instrument {
			continue
		}
		for _, target := range r.Targets {
			ref := LotRef{target.Strategy, target.Lot}
			projected := projectedLotSteps(t.snapshot, small.Instrument, ref)
			delta := target.SignedSteps - projected
			if left == 0 || delta == 0 || (delta > 0) != (small.Side == ledger.Buy) {
				continue
			}
			if !exits[ref] || projected == 0 || (projected > 0) == (delta > 0) {
				if !small.ReduceOnly {
					return nil // an entry is part of the leg: the refused entry is isolated instead
				}
				continue
			}
			steps := min(ledger.AbsSteps(delta), left)
			left -= steps
			out[ref] = heldQty{small.Side, steps, true}
		}
	}
	return out
}

// markHeld records on the definitions that a protective exit is held, for the book.
func (t *pendingTick) markHeld() {
	for n := range t.defs {
		od := &t.defs[n].Order
		if part, ok := t.held[LotRef{od.Strategy, od.Lot}]; ok && od.ProtectionExit() != "" {
			if od.ExitHeld == nil {
				od.ExitHeld = &ledger.HeldExit{SinceMS: t.now, CrossedMS: t.now}
			}
			od.ExitHeld.BelowMinimum = od.ExitHeld.BelowMinimum || part.belowMinimum
		}
	}
}

// projectedLotSteps is the lot's confirmed quantity plus what its acknowledged orders still have to fill, as the
// planner projects it.
func projectedLotSteps(snapshot ledger.AccountSnapshot, instrument string, ref LotRef) (steps int64) {
	for _, lot := range snapshot.Lots {
		if lot.Strategy == ref.Strategy && lot.ID == ref.Lot && lot.Instrument.ID == instrument {
			steps = lot.SignedSteps
		}
	}
	for _, order := range snapshot.Orders {
		if order.State != ledger.OrderAcknowledged && order.State != ledger.OrderPartial || order.Intent.Conditional != nil || order.Intent.Instrument.ID != instrument {
			continue
		}
		for _, a := range order.Intent.Allocations {
			if a.Strategy == ref.Strategy && a.Lot == ref.Lot {
				remaining := a.Steps - order.AllocationFilled[a.ID]
				if a.Side == ledger.Sell {
					remaining = -remaining
				}
				steps += remaining
			}
		}
	}
	return steps
}

// holdRequests is a copy of requests without the held quantities: a held lot's target moves that much back
// towards what it holds, a frozen lot's stays where it is; a lot that then does not move loses its exit intent.
func holdRequests(snapshot ledger.AccountSnapshot, requests []ledger.InstrumentRebalance, held map[LotRef]heldQty, frozen map[LotRef]bool) []ledger.InstrumentRebalance {
	out := slices.Clone(requests)
	for n := range out {
		r := &out[n]
		r.Targets = slices.Clone(r.Targets)
		still := map[LotRef]bool{}
		for i := range r.Targets {
			target := &r.Targets[i]
			ref := LotRef{target.Strategy, target.Lot}
			part, partly := held[ref]
			if !partly && !frozen[ref] {
				continue
			}
			projected := projectedLotSteps(snapshot, r.Instrument.ID, ref)
			switch {
			case frozen[ref]:
				target.SignedSteps = projected
			case part.side == ledger.Buy:
				target.SignedSteps -= part.steps
			default:
				target.SignedSteps += part.steps
			}
			still[ref] = target.SignedSteps == projected
		}
		r.IntentConstraints = slices.DeleteFunc(slices.Clone(r.IntentConstraints), func(intent ledger.EligibleIntent) bool {
			return intent.Kind == ledger.ExitIntent && still[LotRef{intent.Strategy, intent.Lot}]
		})
	}
	return out
}

// workingExit reports an order that may still fill and carries an exit of the lot.
func workingExit(snapshot ledger.AccountSnapshot, ref LotRef) bool {
	return slices.ContainsFunc(snapshot.Orders, func(order ledger.StoredOrder) bool {
		if store.TerminalOrder(string(order.State)) {
			return false
		}
		return slices.ContainsFunc(order.Intent.Allocations, func(a ledger.FillAllocation) bool {
			return a.Kind == ledger.ExitIntent && a.Strategy == ref.Strategy && a.Lot == ref.Lot && a.Steps > order.AllocationFilled[a.ID]
		})
	})
}

// reviewHeldExits judges every held protection against the current price on every tick. While the price is beyond
// the trigger it is planned, so a part the lease allows (a reduction) or that is large enough goes out at once. Once
// the price has left it, it is armed again if the lease is valid and nothing of it is working; while the lease is
// lapsed it is frozen instead, so that not even a part that became a reduction is fired late.
func (t *pendingTick) reviewHeldExits() error {
	if !slices.ContainsFunc(t.defs, func(d ledger.PendingDefinition) bool { return d.Order.ExitHeld != nil }) {
		return nil
	}
	snapshot, err := t.s.AccountStore.Snapshot(t.ctx)
	if err != nil {
		return err
	}
	for n := range t.defs {
		d := &t.defs[n]
		od := &d.Order
		if od.ExitHeld == nil {
			continue
		}
		ref := LotRef{od.Strategy, od.Lot}
		filled, kind := lotFilledSteps(snapshot, od), od.ProtectionExit()
		if kind == "" || filled == 0 || od.Desired == filled {
			od.ExitHeld = nil // sent, closed or replaced
			continue
		}
		q, price, err := PendingQuote(t.quotes, d.Instrument.ID, t.now)
		if err != nil {
			return err
		}
		crossed, err := od.StillCrossed(kind, price, t.now, q.Bar)
		if err != nil {
			return err
		}
		window := od.ExitHeld
		if window.Low.IsZero() || price.LessThan(window.Low) {
			window.Low = price
		}
		if price.GreaterThan(window.High) {
			window.High = price
		}
		if crossed {
			window.CrossedMS = t.now
		}
		lapsed := t.s.Executor.lapsed(od.Strategy)
		switch {
		case crossed: // planned: whatever may be sent goes out; the record stays until the exit is done
		case lapsed || len(od.NativeExitOrders) > 0 || workingExit(snapshot, ref):
			if t.frozen == nil {
				t.frozen = map[LotRef]bool{}
			}
			t.frozen[ref] = true
		default:
			t.s.reportRearmed(d, kind, *window, price, t.now)
			od.RearmProtection(filled)
		}
	}
	return nil
}

// reportRearmed tells that a protection was crossed while it could not be sent and was not fired afterwards.
func (s *SharedAccount) reportRearmed(d *ledger.PendingDefinition, kind ledger.ProtectionKind, window ledger.HeldExit, price dnum.Dec, now int64) {
	od := &d.Order
	side := "long"
	if od.Exit.Side == ledger.Buy {
		side = "short"
	}
	level := od.ProtectionLevels[string(kind)]
	at := func(ms int64) string { return time.UnixMilli(ms).UTC().Format("2006-01-02 15:04 UTC") }
	reason, why := leaseRearmedReason, "held by the lapsed placement lease"
	if window.BelowMinimum {
		reason, why = belowMinimumReason, "below the venue minimum"
	}
	message := fmt.Sprintf("%s of %s (%s) was %s from %s to %s; the price ranged %s to %s and is back beyond no trigger: the stop was not fired late and is armed again",
		kind, d.Instrument.ID, od.Strategy, why, at(window.SinceMS), at(now), window.Low, window.High)
	log.Error("execution: "+message, zap.String("instrument", d.Instrument.ID))
	params := map[string]any{"reason": reason, "symbol": d.Instrument.ID, "instrument": d.Instrument.ID, "strategy": string(od.Strategy),
		"lot": string(od.Lot), "kind": string(kind), "side": side, "from_ms": window.SinceMS, "crossed_to_ms": window.CrossedMS, "to_ms": now,
		"low": window.Low.InexactFloat64(), "high": window.High.InexactFloat64(), "price": price.InexactFloat64(), "crossed": true}
	if level.IsPositive() {
		params["stop_price"] = level.InexactFloat64()
	}
	key := s.AccountKey()
	params["account"], params["venue"], params["currency"] = key.Account, key.VenueSessionIdentity, key.SettlementDomain
	botstatus.Set(botstatus.StopsUnwatched, "rearmed:"+s.conditionScope()+":"+d.Instrument.ID+":"+string(od.Strategy), message, params)
}

// conditionScope tells the account of a status condition apart from the others of this process.
func (s *SharedAccount) conditionScope() string {
	key := s.AccountKey()
	return key.Account + "@" + key.VenueSessionIdentity + "/" + key.SettlementDomain
}

// reportHeldExits opens one stops_unwatched condition per instrument with held exits and clears those of the
// instruments of defs (all of them when defs is nil) that have none any more.
func (s *SharedAccount) reportHeldExits(defs []ledger.PendingDefinition, held map[LotRef]heldQty, frozen map[LotRef]bool) {
	byInstrument := map[string][]map[string]any{}
	seen := map[string]bool{}
	for _, d := range defs {
		id := d.Instrument.ID
		seen[id] = true
		ref := LotRef{d.Order.Strategy, d.Order.Lot}
		part, partly := held[ref]
		if !partly && !frozen[ref] || d.Order.Exit == nil {
			continue
		}
		row := map[string]any{"strategy": string(d.Order.Strategy), "lot": string(d.Order.Lot), "kind": "exit", "side": "long"}
		if d.Order.Exit.Side == ledger.Buy {
			row["side"] = "short"
		}
		row["reason"] = leaseHeldReason
		if partly {
			row["held_steps"] = part.steps
		}
		if part.belowMinimum {
			row["reason"] = belowMinimumReason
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
			botstatus.Clear(botstatus.StopsUnwatched, "lease:"+s.conditionScope()+":"+id)
		}
	}
	for id, rows := range byInstrument {
		sort.Slice(rows, func(i, j int) bool { return fmt.Sprint(rows[i]) < fmt.Sprint(rows[j]) })
		kinds := make([]string, len(rows))
		for i, row := range rows {
			kinds[i] = row["kind"].(string)
		}
		reason, message := leaseHeldReason, fmt.Sprintf("%d exit(s) of %s (%s) are held in part or whole while the placement lease is lapsed: the held quantity could raise the venue position, the rest was sent; it goes out when the lease is renewed and the price is still beyond the trigger",
			len(rows), id, strings.Join(kinds, ", "))
		if !slices.ContainsFunc(rows, func(row map[string]any) bool { return row["reason"] != belowMinimumReason }) {
			reason, message = belowMinimumReason, fmt.Sprintf("%d exit(s) of %s (%s) are below the venue's minimum order, in part or whole: that quantity is not sent until it is large enough, is netted by another exit or becomes a plain reduction",
				len(rows), id, strings.Join(kinds, ", "))
		}
		if !s.heldExits[id] {
			log.Error("execution: "+message, zap.String("instrument", id))
			if s.heldExits == nil {
				s.heldExits = map[string]bool{}
			}
			s.heldExits[id] = true
		}
		key := s.AccountKey()
		botstatus.Set(botstatus.StopsUnwatched, "lease:"+s.conditionScope()+":"+id, message, map[string]any{"reason": reason, "instrument": id, "symbol": id,
			"account": key.Account, "venue": key.VenueSessionIdentity, "currency": key.SettlementDomain, "exits": rows[:min(len(rows), 5)], "exit_count": len(rows)})
	}
}
