package ledger

import (
	"errors"
	"fmt"

	"github.com/banbox/banbot/execution/dnum"
)


// ErrExerciseNotPossible marks an exercise the account cannot carry out (the underlying is not registered, is
// settled in another currency, is not held and cannot be sold short, the option is out of the money, or it is
// not exercisable at that time). The settlement host falls back to closing the position (ExpiryClose).
var ErrExerciseNotPossible = errors.New("execution: option cannot be exercised")


func exerciseErr(bi *BookInst, format string, args ...any) error {
	return fmt.Errorf("%w: %s: %s", ErrExerciseNotPossible, bi.ID, fmt.Sprintf(format, args...))
}


// takeSteps removes n steps from a side: the yesterday bucket first (the oldest quantity), then today's, with
// its share of cost and accrued interest. It returns the removed cost and accrued interest.
func takeSteps(sp *SidePosition, n int64, scale int32) (cost, accrued dnum.Dec) {
	total := sp.Total()
	cost, accrued = PartOf(sp.Cost, n, total, scale), PartOf(sp.Accrued, n, total, scale)
	fromYesterday := min(n, sp.Yesterday)
	sp.Yesterday -= fromYesterday
	sp.Today -= n - fromYesterday
	sp.Cost, sp.Accrued = sp.Cost.Sub(cost), sp.Accrued.Sub(accrued)
	if sp.Total() == 0 {
		sp.Cost, sp.Accrued, sp.Locks, sp.Frozen = dnum.Zero, dnum.Zero, nil, 0
	} else if locked := sp.Locked(); locked > sp.Total() {
		trimLocks(sp, locked-sp.Total())
	}
	return cost, accrued
}


// applyExercise settles a physically delivered option in kind, or an American option early. Long positions
// exercise, short positions are assigned (at expiry only); an option that is out of the money expires worthless.
//
// The option leg is closed at its intrinsic value (profit and loss against the premium, no cash). The
// underlying leg trades the delivered quantity at the strike: cash moves by strike × quantity, while the
// underlying position is booked at the fixing price so that its own profit starts at zero. The two legs
// together change equity by exactly the intrinsic value. The underlying must be registered in the same ledger
// as a fully paid instrument settled in the option's currency; shorts are opened only when its rules allow.
func (b *Book) applyExercise(ev *BookEvent, bi *BookInst, p *Position, res *EventResult) error {
	if !bi.IsOption() || bi.Option == nil {
		return notApplicable(bi, "exercise")
	}
	opt := bi.Option
	atExpiry := ev.AtMS >= opt.ExpiryMS
	if !atExpiry && opt.Exercise != ExerciseAmerican {
		return exerciseErr(bi, "early exercise needs an American option, this one is %q", opt.Exercise)
	}
	if !ev.Price.IsPositive() {
		return errors.New("execution: exercise needs the underlying price")
	}
	payoff := bi.OptionPayoff(ev.Price)
	if !atExpiry && !payoff.IsPositive() {
		return exerciseErr(bi, "out of the money at %s", ev.Price)
	}
	ub, ok := b.Insts[opt.UnderlyingID]
	if payoff.IsPositive() {
		if !ok {
			return exerciseErr(bi, "the underlying %s is not registered in the ledger", opt.UnderlyingID)
		}
		if !ub.IsSpot() || ub.SettlementCurrency != bi.SettlementCurrency {
			return exerciseErr(bi, "the underlying %s is not a fully paid instrument settled in %s", ub.ID, bi.SettlementCurrency)
		}
	}
	before := p.Net()
	var up *Position
	if payoff.IsPositive() {
		var err error
		if up, err = b.PositionPtr(ub); err != nil {
			return err
		}
		if up.Closed {
			return exerciseErr(bi, "the underlying position %s is closed", ub.ID)
		}
	}
	call := opt.Right == "call"
	for _, side := range [2]PosSide{Long, Short} {
		sp := p.Side(side)
		total := sp.Total()
		if total == 0 || side == Short && !atExpiry {
			continue
		}
		n := total
		if side == Long && !atExpiry && ev.Steps > 0 {
			if ev.Steps > total {
				return fmt.Errorf("%w: %s exercises %d of %d steps", ErrExceedsPosition, bi.ID, ev.Steps, total)
			}
			n = ev.Steps
		}
		cost, _ := takeSteps(sp, n, bi.MoneyScale)
		value := bi.Notional(n, payoff) // intrinsic value of the closed quantity
		realized := bi.Pnl(side == Long, cost, value)
		p.Realized = p.Realized.Add(realized)
		res.Realized = res.Realized.Add(realized)
		entry := BookEntry{Instrument: bi.ID, Side: side, Offset: "close", Steps: -n, Price: payoff, Currency: bi.SettlementCurrency, Realized: realized}
		if !payoff.IsPositive() {
			entry.Note = "expired worthless"
			b.Emit(entry)
			continue
		}
		entry.Note = "exercised"
		if side == Short {
			entry.Note = "assigned"
		}
		b.Emit(entry)
		// the underlying leg
		units := dnum.NewFromInt(n).Mul(bi.QuantityStep).Mul(bi.ContractSize).Div(ub.ContractSize)
		usteps := units.Div(ub.QuantityStep)
		if !usteps.Equal(usteps.Floor()) || !usteps.IsPositive() {
			return exerciseErr(bi, "%d option steps are %s underlying steps, not a whole number", n, usteps)
		}
		us := usteps.IntPart()
		buy := call == (side == Long) // a call holder and a put writer buy the underlying
		strikeCash := ub.Notional(us, opt.Strike)
		fixing := ub.Notional(us, ev.Price)
		if buy {
			uside := &up.Long
			uside.Today += us
			uside.Cost = uside.Cost.Add(fixing)
			if ub.lockDays > 0 {
				uside.Locks = append(uside.Locks, LockTranche{Steps: us, Days: ub.lockDays})
			}
			if err := b.settleCash(res, bi.SettlementCurrency, strikeCash.Neg()); err != nil {
				return err
			}
			b.Emit(BookEntry{Instrument: ub.ID, Side: Long, Offset: "open", Steps: us, Today: us, Price: ev.Price, Currency: ub.SettlementCurrency,
				Cash: strikeCash.Neg(), Note: "delivery of " + bi.ID})
			continue
		}
		// sell: reduce the long position, open a short for the rest
		sell := min(us, up.Long.Total())
		if rest := us - sell; rest > 0 && !ub.ShortAllowed() {
			return exerciseErr(bi, "%d underlying steps cannot be delivered: %s is not held and cannot be sold short", rest, ub.ID)
		}
		if sell > 0 {
			basis, _ := takeSteps(&up.Long, sell, ub.MoneyScale)
			value := ub.Notional(sell, ev.Price)
			real := ub.Pnl(true, basis, value)
			up.Realized = up.Realized.Add(real)
			res.Realized = res.Realized.Add(real)
			b.Emit(BookEntry{Instrument: ub.ID, Side: Long, Offset: "close", Steps: -sell, Price: ev.Price, Currency: ub.SettlementCurrency,
				Realized: real, Note: "delivery of " + bi.ID})
		}
		if rest := us - sell; rest > 0 {
			up.Short.Today += rest
			up.Short.Cost = up.Short.Cost.Add(ub.Notional(rest, ev.Price))
			b.Emit(BookEntry{Instrument: ub.ID, Side: Short, Offset: "open", Steps: rest, Today: rest, Price: ev.Price, Currency: ub.SettlementCurrency,
				Note: "delivery of " + bi.ID})
		}
		days := ub.settle.CashDays
		if _, _, err := b.Credit(bi.SettlementCurrency, strikeCash, days, ub.Calendar); err != nil {
			return err
		}
		res.AddCash(bi.SettlementCurrency, strikeCash)
		b.Emit(BookEntry{Instrument: ub.ID, Currency: ub.SettlementCurrency, Cash: strikeCash, Price: opt.Strike, Note: "strike cash of " + bi.ID})
	}
	if atExpiry {
		p.Closed = true
	}
	res.Steps = p.Net() - before
	if len(b.Pending) == 0 {
		b.Emit(BookEntry{Instrument: bi.ID, Price: ev.Price})
	}
	return nil
}
