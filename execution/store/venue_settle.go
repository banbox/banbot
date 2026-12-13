package store

import (
	"context"
	"database/sql"
	"errors"
	"sort"
	"strconv"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)


// Venue-side settlement facts. A venue settles its own options and bonds: coupon payments, redemption at
// maturity, expiry (cash-settled intrinsic, worthless or delivered). Those happen while the engine runs or while
// it is down, and the account only learns of them from the venue's snapshot (cash and positions). The precedence
// is: the venue's report is the fact and the scheduled ledger event is the plan.
//
// ExplainVenueSettlement runs before the account reconciles. It books the event the venue's snapshot proves,
// under the same deterministic id the SettleEmitter uses ("coupon:<id>:<at>", "redeem:", "expiry:", "expclose:"),
// so a scheduled event arriving later finds the id taken (SettleHost tolerates ErrEventReused for these kinds) or
// a position that is already gone, and one arriving earlier makes this a no-op.
//
// Explained, each only when the venue's cash (and for a delivery its underlying position) equals the amount the
// event books to the last unit, so that nothing is guessed:
//   - a coupon the venue paid since the ledger last ran: a held bond whose scheduled coupon dates after the last
//     rolled day are not booked; the cash difference is exactly units x coupon per unit for the longest prefix of
//     them that proves it (the final coupon comes with the redemption);
//   - a bond redeemed at par (the final coupon as above);
//   - a cash-settled option that expired worthless or at an intrinsic value the remaining cash difference proves
//     (exactly one option may take the remainder);
//   - a physically delivered option that expired: worthless (no cash, no delivery), or delivered (the underlying
//     moved by the contract's units and the cash by the strike of them). The venue reports no fixing: the
//     underlying's last mark stands in for it when it is in the money, else one price tick in the money.
//
// Not explained, the reconciliation freezes with its typed mismatch: early exercise or assignment, a quantity that
// is merely reduced, several options expiring together with an unproven split, any cash the above does not prove.
func (s *Store) ExplainVenueSettlement(ctx context.Context, venueCash dnum.Dec, venuePositions map[string]int64, nowMS int64) (int, error) {
	snap, err := s.Snapshot(ctx)
	if err != nil {
		return 0, err
	}
	held := map[string]int64{}
	byID := map[string]ledger.Instrument{}
	for _, p := range snap.ActualPositions {
		if p.SignedSteps != 0 {
			held[p.Instrument.ID] = p.SignedSteps
			byID[p.Instrument.ID] = p.Instrument
		}
	}
	var due []ledger.Instrument     // options and bonds the venue no longer reports and that are due
	var carried []ledger.Instrument // bonds still held: their coupons
	for id, steps := range held {
		inst := byID[id]
		isBond := inst.Bond != nil && inst.Bond.Known()
		isOption := inst.IsOption() && inst.Option != nil && inst.Option.ExpiryMS > 0 && inst.Option.ExpiryMS <= nowMS
		switch {
		case isBond && venuePositions[id] == steps:
			carried = append(carried, inst)
		case venuePositions[id] != 0:
		case isBond && inst.Bond.MaturityMS > 0 && inst.Bond.MaturityMS <= nowMS, isOption:
			due = append(due, inst)
		}
	}
	if len(due) == 0 && len(carried) == 0 {
		return 0, nil
	}
	sort.Slice(due, func(i, j int) bool { return due[i].ID < due[j].ID })
	sort.Slice(carried, func(i, j int) bool { return carried[i].ID < carried[j].ID })
	remainder := venueCash.Sub(snap.AccountSettledCash)

	var options []ledger.Instrument
	var terminal []ledger.BookEvent
	for _, inst := range due {
		if inst.Bond != nil {
			remainder = remainder.Sub(inst.Notional(held[inst.ID], dnum.NewFromInt(100)))
			terminal = append(terminal, ledger.BookEvent{ID: "redeem:" + inst.ID, Kind: ledger.EventRedeem, Instrument: inst.ID, AtMS: inst.Bond.MaturityMS, Price: dnum.NewFromInt(100)})
			continue
		}
		options = append(options, inst)
	}

	coupons, err := s.dueCoupons(ctx, append(append([]ledger.Instrument{}, carried...), bondsOf(due)...), held, nowMS)
	if err != nil {
		return 0, err
	}
	// the longest prefix of the due coupons the cash proves
	var booked []dueCoupon
	if len(options) == 0 && !remainder.IsZero() {
		sum := dnum.Zero
		for _, c := range coupons {
			sum = sum.Add(c.amount)
		}
		for k := len(coupons); k >= 0; k-- {
			if sum.Equal(remainder) {
				booked, remainder = coupons[:k], dnum.Zero
				break
			}
			if k > 0 {
				sum = sum.Sub(coupons[k-1].amount)
			}
		}
	}

	var events []ledger.BookEvent
	switch {
	case len(options) == 0:
		if !remainder.IsZero() {
			return 0, nil // the venue's cash is not what the due events book: not proven
		}
	case len(options) == 1 && len(coupons) == 0:
		ev, ok := s.explainOption(ctx, options[0], held, byID, venueCash, venuePositions, remainder, nowMS)
		if !ok {
			return 0, nil
		}
		events = append(events, ev)
	default:
		return 0, nil
	}
	var all []ledger.BookEvent
	for _, c := range booked {
		all = append(all, c.event)
	}
	all = append(all, terminal...)
	all = append(all, events...)
	applied := 0
	for _, ev := range all {
		ok, err := s.ApplyBookEvent(ctx, ev)
		if errors.Is(err, ledger.ErrEventReused) {
			continue // the scheduled event booked it first
		}
		if err != nil {
			return applied, err
		}
		if ok {
			applied++
		}
	}
	return applied, nil
}


func bondsOf(insts []ledger.Instrument) []ledger.Instrument {
	var out []ledger.Instrument
	for _, inst := range insts {
		if inst.Bond != nil {
			out = append(out, inst)
		}
	}
	return out
}


type dueCoupon struct {
	event  ledger.BookEvent
	amount dnum.Dec
}


// dueCoupons lists the scheduled coupons of the bonds that are due (their pay date has passed), later than the
// last trading day the ledger rolled for the bond's calendar, and not booked yet, in time order. A coupon before
// that day was settled while the ledger was running (or before the account held the bond).
func (s *Store) dueCoupons(ctx context.Context, bonds []ledger.Instrument, held map[string]int64, nowMS int64) ([]dueCoupon, error) {
	if len(bonds) == 0 {
		return nil, nil
	}
	state, err := s.SettleState(ctx)
	if err != nil {
		return nil, err
	}
	var out []dueCoupon
	for _, inst := range bonds {
		day := state.Days[inst.Calendar]
		if day <= 0 || inst.Bond == nil || !inst.Bond.Known() {
			continue
		}
		loc, err := inst.Bond.Location()
		if err != nil {
			continue
		}
		floor := time.Date(int(day/10000), time.Month(day/100%100), int(day%100), 0, 0, 0, 0, loc).UnixMilli()
		list, err := inst.Bond.Coupons(floor-1, min(nowMS, inst.Bond.MaturityAtMS()))
		if err != nil {
			return nil, err
		}
		scale := s.moneyScale(inst, inst.SettlementCurrency)
		units := dnum.NewFromInt(held[inst.ID]).Mul(inst.QuantityStep)
		for _, c := range list {
			id := "coupon:" + inst.ID + ":" + strconv.FormatInt(c.AtMS, 10)
			known, err := s.eventKnown(ctx, id)
			if err != nil {
				return nil, err
			}
			if known || !(c.PerUnit > 0) {
				continue
			}
			per := dnum.NewFromFloat(c.PerUnit)
			out = append(out, dueCoupon{amount: units.Mul(per).Round(scale),
				event: ledger.BookEvent{ID: id, Kind: ledger.EventCoupon, Instrument: inst.ID, AtMS: c.AtMS, PerUnit: per}})
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].event.AtMS < out[j].event.AtMS })
	return out, nil
}


// eventKnown reports whether an event id is recorded on the account.
func (s *Store) eventKnown(ctx context.Context, id string) (bool, error) {
	known := false
	err := s.ReadRecord(ctx, func(tx *StoreTxn) error {
		_, _, err := tx.Repo.Event(id)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		known = err == nil
		return err
	})
	return known, err
}


// explainOption proves the expiry of one option from the venue's cash (and, for a delivery, the underlying).
func (s *Store) explainOption(ctx context.Context, inst ledger.Instrument, held map[string]int64, byID map[string]ledger.Instrument,
	venueCash dnum.Dec, venuePositions map[string]int64, remainder dnum.Dec, nowMS int64) (ledger.BookEvent, bool) {
	none := ledger.BookEvent{}
	opt := inst.Option
	steps := held[inst.ID]
	units := ledger.AbsSteps(steps)
	unit := inst.Notional(1, dnum.NewFromInt(1))
	if !unit.IsPositive() {
		return none, false
	}
	if opt.Physical() {
		return s.explainPhysical(ctx, inst, held, venuePositions, remainder, nowMS)
	}
	intrinsic := remainder.Abs().Div(unit).Div(dnum.NewFromInt(units))
	if (steps > 0) != !remainder.IsNegative() && !remainder.IsZero() {
		return none, false // a long option cannot pay out and a short one cannot collect
	}
	fixing := opt.Strike.Add(intrinsic)
	if opt.Right == "put" {
		fixing = opt.Strike.Sub(intrinsic)
	}
	ticks := intrinsic.Div(inst.PriceTick)
	if !ticks.Equal(ticks.Floor()) || !fixing.IsPositive() || !inst.Notional(units, intrinsic).Equal(remainder.Abs()) {
		return none, false // the amount is not a whole intrinsic value: not proven
	}
	return ledger.BookEvent{ID: "expiry:" + inst.ID, Kind: ledger.EventExpiry, Instrument: inst.ID, AtMS: opt.ExpiryMS, Price: fixing}, true
}


// explainPhysical proves the expiry of a physically delivered option: worthless (nothing moved) or delivered.
func (s *Store) explainPhysical(ctx context.Context, inst ledger.Instrument, held map[string]int64, venuePositions map[string]int64,
	remainder dnum.Dec, nowMS int64) (ledger.BookEvent, bool) {
	none := ledger.BookEvent{}
	opt := inst.Option
	steps := held[inst.ID]
	s.boundMu.RLock()
	under, known := s.bound[opt.UnderlyingID]
	s.boundMu.RUnlock()
	if !known {
		return none, false
	}
	// the identity the scheduled event of the account's exercise policy carries (SettleEmitter.Track)
	exercise := false
	if bound, err := s.BoundInstrument(inst); err == nil && bound.Rules != nil {
		exercise = bound.Rules.Settlement().ExercisePolicy == "exercise"
	}
	moved := venuePositions[under.ID] - held[under.ID]
	if moved == 0 {
		if !remainder.IsZero() {
			return none, false
		}
		if exercise {
			return ledger.BookEvent{ID: "exercise:" + inst.ID, Kind: ledger.EventExercise, Instrument: inst.ID, AtMS: opt.ExpiryMS, Price: opt.Strike}, true
		}
		return ledger.BookEvent{ID: "expclose:" + inst.ID, Kind: ledger.EventExpiryClose, Instrument: inst.ID, AtMS: opt.ExpiryMS, Price: dnum.Zero}, true
	}
	// the underlying a whole contract delivers, long call / short put receive it, long put / short call give it
	units := dnum.NewFromInt(ledger.AbsSteps(steps)).Mul(inst.QuantityStep).Mul(inst.ContractSize).Div(under.ContractSize)
	usteps := units.Div(under.QuantityStep)
	if !usteps.Equal(usteps.Floor()) || !usteps.IsPositive() {
		return none, false
	}
	receives := (opt.Right == "call") == (steps > 0)
	want := usteps.IntPart()
	cash := under.Notional(want, opt.Strike)
	if receives {
		cash = cash.Neg()
	} else {
		want = -want
	}
	if moved != want || !remainder.Equal(cash) {
		return none, false
	}
	fixing, ok := s.Env().Mark(ctx, under.ID, nowMS)
	if !ok || !opt.Payoff(fixing).IsPositive() {
		fixing = opt.Strike.Add(inst.PriceTick)
		if opt.Right == "put" {
			fixing = opt.Strike.Sub(inst.PriceTick)
		}
		if !fixing.IsPositive() {
			return none, false
		}
	}
	id := "exercise:"
	if !exercise {
		id = "expclose:" // the venue delivered although the account's policy closes: the delivery is the fact
	}
	return ledger.BookEvent{ID: id + inst.ID, Kind: ledger.EventExercise, Instrument: inst.ID, AtMS: opt.ExpiryMS, Price: fixing}, true
}
