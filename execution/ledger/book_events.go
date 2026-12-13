package ledger

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"

	"github.com/banbox/banbot/execution/dnum"
)


// EventResult reports what a BookEvent did.
type EventResult struct {
	Applied bool
	// Cash is the change of cash (settled + unsettled) per currency.
	Cash map[string]dnum.Dec
	// Realized is the profit realised in the instrument's settlement currency.
	Realized dnum.Dec
	// Steps is the signed change of the instrument's net quantity.
	Steps int64
}


func (r *EventResult) AddCash(currency string, amount dnum.Dec) {
	if amount.IsZero() {
		return
	}
	if r.Cash == nil {
		r.Cash = map[string]dnum.Dec{}
	}
	r.Cash[currency] = r.Cash[currency].Add(amount)
}


func eventPrint(ev *BookEvent) (uint64, error) {
	cp := *ev // a copy escapes into the encoder, so that ev itself stays on the caller's stack
	body, err := json.Marshal(&cp)
	if err != nil {
		return 0, err
	}
	h := fnv.New64a()
	h.Write(body)
	return h.Sum64(), nil
}


// Apply books one ledger event. It is atomic and idempotent by ev.ID.
//
// The events and what they do:
//
//   - Deposit / Withdraw / Convert: cash movements. A withdrawal is limited to withdrawable cash.
//   - RollDay: a new trading day of one calendar begins. Today's quantity of every instrument on that
//     calendar becomes yesterday's, T+N sell locks and unsettled cash tranches age by one day and are
//     released when due. The caller issues exactly one RollDay per trading day, in order.
//   - MarkToMarket: daily settlement of a contract (rule set: daily_mark). The variation against the
//     position's basis is realised to cash and the basis becomes the settlement price.
//   - Funding: perpetual funding (rule set: funding). Rate × notional at Price, paid by longs when
//     positive; or the venue's explicit Amount.
//   - Swap: overnight financing (rule set: swap). PerUnit per long unit and PerUnitShort per short unit,
//     or the venue's explicit Amount.
//   - Dividend: at the ex-date the entitlement (PerUnit × quantity, less TaxRate) becomes a receivable;
//     short positions owe it. DividendPay moves it to cash on the pay date.
//   - Split: quantity is multiplied by Ratio and the cost basis kept; the fraction of a step that cannot
//     be held is cashed at Price. Bonus issues are splits with Ratio = 1 + bonus per unit.
//   - Rights: Steps new units (at most Ratio × long quantity) are subscribed at Price.
//   - Expiry: a dated contract is cash-settled at Price (an option at its payoff for fixing Price, when its
//     delivery is cash or unknown). Physical delivery of a future, and of an option that was not routed to
//     Exercise or ExpiryClose, returns an UnsupportedError.
//   - ExpiryClose: a physically delivered option is cashed out at Price per unit (the last premium) because
//     delivery is not carried out (the default Settlement.ExercisePolicy "auto_close").
//   - Exercise: an option is exercised into the underlying position of the same ledger (see applyExercise);
//     with Steps and before the expiry it is an early exercise of an American option.
//   - Redeem: a bond is redeemed at Price per 100 of face (the last coupon is a separate Coupon event).
//   - Delist: the position is cashed out at Price per unit (zero for a total loss).
//   - Coupon: bond interest PerUnit is paid; accrued interest bought with the position is netted from income.
//     With PayAtMS after AtMS (record or ex-date convention) the amount is a receivable that CouponPay pays.
//   - VenuePosition: the venue's position report restates the today / yesterday split.
func (b *Book) Apply(ev BookEvent) (EventResult, error) {
	var res EventResult
	var print uint64 // the content fingerprint is only needed to tell a replay from a reused identity
	if b.seen != nil {
		var err error
		if print, err = eventPrint(&ev); err != nil {
			return res, err
		}
	}
	applied, err := b.run(ev.ID, string(ev.Kind), ev.AtMS, print, func() error { return b.ApplyInto(&ev, &res) })
	res.Applied = applied
	if !applied {
		res.Cash, res.Realized, res.Steps = nil, dnum.Zero, 0
	}
	return res, err
}


func (b *Book) ApplyInto(ev *BookEvent, res *EventResult) error {
	switch ev.Kind {
	case EventDeposit, EventWithdraw:
		return b.applyTransfer(ev, res)
	case EventConvert:
		return b.applyConvert(ev, res)
	case EventRollDay:
		return b.applyRoll(ev, res)
	case EventDividendPay, EventCouponPay:
		return b.applyDividendPay(ev, res)
	}
	bi, err := b.inst(ev.Instrument)
	if err != nil {
		return err
	}
	p, err := b.PositionPtr(bi)
	if err != nil {
		return err
	}
	if p.Closed {
		return fmt.Errorf("%w: %s", ErrPositionClosed, bi.ID)
	}
	switch ev.Kind {
	case EventMarkToMarket:
		return b.applyMark(ev, bi, p, res)
	case EventFunding:
		return b.applyFunding(ev, bi, p, res)
	case EventSwap:
		return b.applySwap(ev, bi, p, res)
	case EventDividend:
		return b.applyDividend(ev, bi, p, res)
	case EventSplit:
		return b.applySplit(ev, bi, p, res)
	case EventRights:
		return b.applyRights(ev, bi, p, res)
	case EventExpiry, EventDelist, EventRedeem, EventExpiryClose:
		return b.applyTerminal(ev, bi, p, res)
	case EventExercise:
		return b.applyExercise(ev, bi, p, res)
	case EventCoupon:
		return b.applyCoupon(ev, bi, p, res)
	case EventVenuePosition:
		return b.applyVenuePosition(ev, bi, p)
	}
	return fmt.Errorf("execution: unknown ledger event kind %q", ev.Kind)
}


func notApplicable(bi *BookInst, what string) error {
	return fmt.Errorf("%w: %s has no %s", ErrNotApplicable, bi.ID, what)
}


func (b *Book) applyTransfer(ev *BookEvent, res *EventResult) error {
	if !ev.Amount.IsPositive() {
		return errors.New("execution: cash transfer needs a positive amount")
	}
	c, err := b.cashOf(ev.Currency)
	if err != nil {
		return err
	}
	amount := ev.Amount
	if ev.Kind == EventWithdraw {
		if amount.GreaterThan(c.Withdrawable()) {
			return fmt.Errorf("%w: %s withdrawable %s, requested %s", ErrInsufficientCash, ev.Currency, c.Withdrawable(), amount)
		}
		amount = amount.Neg()
	}
	c.Available = c.Available.Add(amount)
	res.AddCash(ev.Currency, amount)
	b.Emit(BookEntry{Currency: ev.Currency, Cash: amount})
	return nil
}


func (b *Book) applyConvert(ev *BookEvent, res *EventResult) error {
	if !ev.Amount.IsPositive() || !ev.Rate.IsPositive() || ev.Currency == ev.ToCurrency {
		return errors.New("execution: conversion needs a positive amount, a rate and two currencies")
	}
	from, err := b.cashOf(ev.Currency)
	if err != nil {
		return err
	}
	to, err := b.cashOf(ev.ToCurrency)
	if err != nil {
		return err
	}
	if ev.Amount.GreaterThan(from.Withdrawable()) {
		return fmt.Errorf("%w: %s", ErrInsufficientCash, ev.Currency)
	}
	got := ev.Amount.Mul(ev.Rate).Round(b.scale(ev.ToCurrency))
	from.Available = from.Available.Sub(ev.Amount)
	to.Available = to.Available.Add(got)
	res.AddCash(ev.Currency, ev.Amount.Neg())
	res.AddCash(ev.ToCurrency, got)
	b.Emit(BookEntry{Currency: ev.Currency, Cash: ev.Amount.Neg(), Price: ev.Rate})
	b.Emit(BookEntry{Currency: ev.ToCurrency, Cash: got, Price: ev.Rate})
	return nil
}


func (b *Book) applyRoll(ev *BookEvent, res *EventResult) error {
	if ev.TradingDay <= 0 {
		return errors.New("execution: day roll needs a trading day")
	}
	if err := b.TouchDays(); err != nil {
		return err
	}
	if last := b.Days[ev.Calendar]; ev.TradingDay <= last {
		return fmt.Errorf("execution: trading day %d of calendar %q is not after the last rolled day %d", ev.TradingDay, ev.Calendar, last)
	}
	if err := b.LoadAll(); err != nil {
		return err
	}
	b.Days[ev.Calendar] = ev.TradingDay
	for _, id := range SortedKeys(b.Pos) {
		p := b.Pos[id]
		if p.Calendar != ev.Calendar || p.Closed {
			continue
		}
		if p.Long.Today == 0 && p.Short.Today == 0 && len(p.Long.Locks) == 0 && len(p.Short.Locks) == 0 {
			continue
		}
		p = b.heldPosition(id)
		for _, side := range [2]PosSide{Long, Short} {
			sp := p.Side(side)
			moved := sp.Today
			sp.Yesterday, sp.Today = sp.Yesterday+moved, 0
			released := int64(0)
			kept := sp.Locks[:0]
			for _, l := range sp.Locks {
				if l.Days--; l.Days > 0 {
					kept = append(kept, l)
				} else {
					released += l.Steps
				}
			}
			if sp.Locks = kept; len(kept) == 0 {
				sp.Locks = nil
			}
			if moved != 0 || released != 0 {
				e := BookEntry{Instrument: id, Side: side, Today: -moved, Yesterday: moved}
				if released != 0 {
					e.Note = fmt.Sprintf("sell lock released: %d", released)
				}
				b.Emit(e)
			}
		}
	}
	for _, currency := range SortedKeys(b.CashByCurrency) {
		due := false
		for _, t := range b.CashByCurrency[currency].Unsettled {
			due = due || t.Calendar == ev.Calendar
		}
		if !due {
			continue
		}
		c, err := b.cashOf(currency)
		if err != nil {
			return err
		}
		settled := dnum.Zero
		kept := c.Unsettled[:0]
		for _, t := range c.Unsettled {
			if t.Calendar == ev.Calendar {
				if t.Days--; t.Days <= 0 {
					settled = settled.Add(t.Amount)
					continue
				}
			}
			kept = append(kept, t)
		}
		if c.Unsettled = kept; len(kept) == 0 {
			c.Unsettled = nil
		}
		if !settled.IsZero() {
			c.Available = c.Available.Add(settled)
			b.Emit(BookEntry{Currency: currency, Cash: settled, Unsettled: settled.Neg(), Note: "settled"})
		}
	}
	if len(b.Pending) == 0 && b.journaling() {
		b.Emit(BookEntry{Note: fmt.Sprintf("%s %d", ev.Calendar, ev.TradingDay)})
	}
	return nil
}


// settleCash credits an event's cash to settled cash of the currency and records the result.
func (b *Book) settleCash(res *EventResult, currency string, amount dnum.Dec) error {
	if _, _, err := b.Credit(currency, amount, 0, ""); err != nil {
		return err
	}
	res.AddCash(currency, amount)
	return nil
}


func (b *Book) applyMark(ev *BookEvent, bi *BookInst, p *Position, res *EventResult) error {
	if !bi.settle.DailyMark || bi.IsCashSettled() {
		return notApplicable(bi, "daily mark-to-market")
	}
	if !ev.Price.IsPositive() {
		return errors.New("execution: mark-to-market needs a settlement price")
	}
	total := dnum.Zero
	for _, side := range [2]PosSide{Long, Short} {
		sp := p.Side(side)
		if sp.Total() == 0 {
			continue
		}
		value := bi.Notional(sp.Total(), ev.Price)
		variation := bi.Pnl(side == Long, sp.Cost, value)
		sp.Cost = value
		total = total.Add(variation)
		b.Emit(BookEntry{Instrument: bi.ID, Side: side, Price: ev.Price, Currency: bi.SettlementCurrency, Cash: variation, Realized: variation})
	}
	p.LastSettle = ev.Price
	p.Realized = p.Realized.Add(total)
	res.Realized = total
	if len(b.Pending) == 0 {
		b.Emit(BookEntry{Instrument: bi.ID, Price: ev.Price, Currency: bi.SettlementCurrency})
	}
	return b.settleCash(res, bi.SettlementCurrency, total)
}


func (b *Book) applyFunding(ev *BookEvent, bi *BookInst, p *Position, res *EventResult) error {
	if !bi.HasPerpetualFunding() {
		return notApplicable(bi, "funding")
	}
	amount := ev.Amount
	if amount.IsZero() {
		if !ev.Price.IsPositive() {
			return errors.New("execution: funding needs a rate with a mark price, or an amount")
		}
		// longs pay a positive rate, shorts receive it
		long := bi.Notional(p.Long.Total(), ev.Price).Mul(ev.Rate).Round(bi.MoneyScale)
		short := bi.Notional(p.Short.Total(), ev.Price).Mul(ev.Rate).Round(bi.MoneyScale)
		amount = short.Sub(long)
	}
	p.Funding = p.Funding.Add(amount)
	b.Emit(BookEntry{Instrument: bi.ID, Price: ev.Price, Currency: bi.SettlementCurrency, Cash: amount})
	return b.settleCash(res, bi.SettlementCurrency, amount)
}


func (b *Book) units(bi *BookInst, steps int64) dnum.Dec {
	return dnum.NewFromInt(steps).Mul(bi.QuantityStep)
}


func (b *Book) eventCurrency(ev *BookEvent, bi *BookInst) string {
	if ev.Currency != "" {
		return ev.Currency
	}
	return bi.SettlementCurrency
}


func (b *Book) applySwap(ev *BookEvent, bi *BookInst, p *Position, res *EventResult) error {
	if !bi.settle.Swap {
		return notApplicable(bi, "overnight swap")
	}
	currency := b.eventCurrency(ev, bi)
	amount := ev.Amount
	if amount.IsZero() {
		amount = b.units(bi, p.Long.Total()).Mul(ev.PerUnit).Add(b.units(bi, p.Short.Total()).Mul(ev.PerUnitShort)).Round(b.scale(currency))
	}
	if currency == bi.SettlementCurrency {
		p.Funding = p.Funding.Add(amount)
	}
	b.Emit(BookEntry{Instrument: bi.ID, Currency: currency, Cash: amount})
	return b.settleCash(res, currency, amount)
}


func (b *Book) applyDividend(ev *BookEvent, bi *BookInst, p *Position, res *EventResult) error {
	if bi.Rules != nil && !bi.settle.Dividend {
		return notApplicable(bi, "dividends")
	}
	if !ev.PerUnit.IsPositive() || ev.TaxRate.IsNegative() || ev.TaxRate.GreaterThanOrEqual(dnum.NewFromInt(1)) {
		return errors.New("execution: dividend needs a positive amount per unit and a tax rate below 1")
	}
	currency := b.eventCurrency(ev, bi)
	scale := b.scale(currency)
	gross := b.units(bi, p.Long.Total()).Mul(ev.PerUnit)
	net := gross.Mul(dnum.NewFromInt(1).Sub(ev.TaxRate)).Round(scale)
	owed := b.units(bi, p.Short.Total()).Mul(ev.PerUnit).Round(scale)
	amount := net.Sub(owed)
	if amount.IsZero() {
		b.Emit(BookEntry{Instrument: bi.ID, Currency: currency, Price: ev.PerUnit})
		return nil
	}
	r, err := b.receivable(ev.ID, true)
	if err != nil {
		return err
	}
	*r = Receivable{ID: ev.ID, Instrument: bi.ID, Currency: currency, Amount: amount}
	if ev.PayAtMS > ev.AtMS {
		r.PayAtMS = ev.PayAtMS
	}
	c, err := b.cashOf(currency)
	if err != nil {
		return err
	}
	c.Receivable = c.Receivable.Add(amount)
	b.Emit(BookEntry{Instrument: bi.ID, Currency: currency, Price: ev.PerUnit, Receivable: amount})
	return nil
}


func (b *Book) applyDividendPay(ev *BookEvent, res *EventResult) error {
	r, err := b.receivable(ev.Ref, false)
	if err != nil {
		return err
	}
	if r == nil {
		return fmt.Errorf("%w: no receivable for %q", ErrNoReceivable, ev.Ref)
	}
	if r.Amount.IsZero() {
		return fmt.Errorf("%w: dividend %q was already paid", ErrNoReceivable, ev.Ref)
	}
	c, err := b.cashOf(r.Currency)
	if err != nil {
		return err
	}
	amount := r.Amount
	c.Receivable = c.Receivable.Sub(amount)
	c.Available = c.Available.Add(amount)
	r.Amount = dnum.Zero
	if bi, ok := b.Insts[r.Instrument]; ok && bi.SettlementCurrency == r.Currency {
		p, err := b.PositionPtr(bi)
		if err != nil {
			return err
		}
		p.Income = p.Income.Add(amount).Sub(r.Accrued)
	}
	res.AddCash(r.Currency, amount)
	b.Emit(BookEntry{Instrument: r.Instrument, Currency: r.Currency, Cash: amount, Receivable: amount.Neg()})
	return nil
}


func (b *Book) applySplit(ev *BookEvent, bi *BookInst, p *Position, res *EventResult) error {
	if !ev.Ratio.IsPositive() || ev.Price.IsNegative() {
		return errors.New("execution: split needs a positive ratio")
	}
	scale := func(n int64) int64 { return dnum.NewFromInt(n).Mul(ev.Ratio).Floor().IntPart() }
	before := p.Net()
	for _, side := range [2]PosSide{Long, Short} {
		sp := p.Side(side)
		total := sp.Total()
		if total == 0 {
			continue
		}
		exact := dnum.NewFromInt(total).Mul(ev.Ratio)
		whole := exact.Floor().IntPart()
		fraction := exact.Sub(dnum.NewFromInt(whole)) // steps that cannot be held
		yesterday := min(scale(sp.Yesterday), whole)
		today := whole - yesterday
		e := BookEntry{Instrument: bi.ID, Side: side, Steps: whole - total, Today: today - sp.Today, Yesterday: yesterday - sp.Yesterday,
			Price: ev.Price, Currency: bi.SettlementCurrency, Note: "ratio " + ev.Ratio.String()}
		if fraction.IsPositive() {
			// cash in lieu: the fraction leaves the position with its share of the basis
			basis := sp.Cost.Mul(fraction).DivRound(exact, bi.MoneyScale)
			cash := fraction.Mul(bi.QuantityStep).Mul(bi.ContractSize).Mul(ev.Price).Round(bi.MoneyScale)
			realized := bi.Pnl(side == Long, basis, cash)
			sp.Cost = sp.Cost.Sub(basis)
			p.Realized = p.Realized.Add(realized)
			res.Realized = res.Realized.Add(realized)
			paid := Signed(side == Long, cash)
			if !bi.IsCashSettled() {
				paid = realized
			}
			if err := b.settleCash(res, bi.SettlementCurrency, paid); err != nil {
				return err
			}
			e.Cash, e.Realized = paid, realized
		}
		sp.Today, sp.Yesterday = today, yesterday
		sp.Frozen = min(scale(sp.Frozen), whole)
		locked := int64(0)
		for n := range sp.Locks {
			sp.Locks[n].Steps = scale(sp.Locks[n].Steps)
			locked += sp.Locks[n].Steps
		}
		if locked > whole {
			trimLocks(sp, locked-whole)
		}
		if whole == 0 {
			sp.Cost, sp.Accrued, sp.Locks = dnum.Zero, dnum.Zero, nil
		}
		b.Emit(e)
	}
	if p.LastSettle.IsPositive() {
		p.LastSettle = p.LastSettle.Div(ev.Ratio)
	}
	res.Steps = p.Net() - before
	if len(b.Pending) == 0 && b.journaling() {
		b.Emit(BookEntry{Instrument: bi.ID, Note: "ratio " + ev.Ratio.String()})
	}
	return nil
}


func (b *Book) applyRights(ev *BookEvent, bi *BookInst, p *Position, res *EventResult) error {
	if !bi.IsSpot() {
		return notApplicable(bi, "rights issues")
	}
	if !ev.Ratio.IsPositive() || !ev.Price.IsPositive() || ev.Steps < 0 {
		return errors.New("execution: rights issue needs an entitlement ratio, a price and the subscribed quantity")
	}
	entitled := dnum.NewFromInt(p.Long.Total()).Mul(ev.Ratio).Floor().IntPart()
	if ev.Steps > entitled {
		return fmt.Errorf("%w: %s rights entitlement is %d steps", ErrExceedsPosition, bi.ID, entitled)
	}
	if ev.Steps == 0 {
		b.Emit(BookEntry{Instrument: bi.ID, Price: ev.Price, Note: "rights lapsed"})
		return nil
	}
	paid := bi.Notional(ev.Steps, ev.Price)
	sp := &p.Long
	sp.Today += ev.Steps
	sp.Cost = sp.Cost.Add(paid)
	if bi.lockDays > 0 {
		sp.Locks = append(sp.Locks, LockTranche{Steps: ev.Steps, Days: bi.lockDays})
	}
	res.Steps = ev.Steps
	b.Emit(BookEntry{Instrument: bi.ID, Side: Long, Offset: "open", Steps: ev.Steps, Today: ev.Steps, Price: ev.Price,
		Currency: bi.SettlementCurrency, Cash: paid.Neg()})
	return b.settleCash(res, bi.SettlementCurrency, paid.Neg())
}


func (b *Book) applyTerminal(ev *BookEvent, bi *BookInst, p *Position, res *EventResult) error {
	if ev.Price.IsNegative() {
		return errors.New("execution: settlement price cannot be negative")
	}
	price := ev.Price
	note := ""
	switch ev.Kind {
	case EventExpiry:
		if !bi.IsDated() {
			return notApplicable(bi, "expiry")
		}
		if bi.ExpiryMS > 0 && ev.AtMS < bi.ExpiryMS {
			return errors.New("execution: expiry settlement before the contract's expiry")
		}
		if bi.IsOption() {
			if bi.Option.Physical() {
				return Unsupported("physical delivery of an option at expiry (it is exercised or closed before: Exercise, ExpiryClose)", bi.ID)
			}
			price = bi.OptionPayoff(ev.Price)
		} else if bi.settle.Delivery == "physical" {
			return Unsupported("physical delivery at expiry", bi.ID)
		} else if !price.IsPositive() {
			return errors.New("execution: expiry needs a final settlement price")
		}
	case EventRedeem:
		if bi.Bond == nil {
			return notApplicable(bi, "redemption")
		}
		if ev.AtMS < bi.Bond.MaturityAtMS() {
			return errors.New("execution: redemption before the bond's maturity")
		}
		if !price.IsPositive() {
			return errors.New("execution: redemption needs a price")
		}
	case EventExpiryClose:
		if !bi.IsOption() {
			return notApplicable(bi, "expiry close")
		}
		note = "closed before physical delivery"
	}
	before := p.Net()
	for _, side := range [2]PosSide{Long, Short} {
		sp := p.Side(side)
		total := sp.Total()
		if total == 0 {
			continue
		}
		value := bi.Notional(total, price)
		if bi.IsInverse() && !price.IsPositive() {
			return errors.New("execution: inverse contract needs a positive settlement price")
		}
		realized := bi.Pnl(side == Long, sp.Cost, value)
		// interest bought with the position and not recovered by a coupon is lost with it
		realized = realized.Sub(Signed(side == Long, sp.Accrued))
		paid := realized
		if bi.IsCashSettled() {
			paid = Signed(side == Long, value)
		}
		p.Realized = p.Realized.Add(realized)
		res.Realized = res.Realized.Add(realized)
		if err := b.settleCash(res, bi.SettlementCurrency, paid); err != nil {
			return err
		}
		b.Emit(BookEntry{Instrument: bi.ID, Side: side, Offset: "close", Steps: -total, Today: -sp.Today, Yesterday: -sp.Yesterday,
			Price: price, Currency: bi.SettlementCurrency, Cash: paid, Realized: realized, Note: note})
		*sp = SidePosition{}
	}
	p.Closed = true
	res.Steps = -before
	if len(b.Pending) == 0 {
		b.Emit(BookEntry{Instrument: bi.ID, Price: price})
	}
	return nil
}


func (b *Book) applyCoupon(ev *BookEvent, bi *BookInst, p *Position, res *EventResult) error {
	if !bi.settle.Accrued {
		return notApplicable(bi, "coupon payments")
	}
	if !ev.PerUnit.IsPositive() {
		return errors.New("execution: coupon needs a positive amount per unit")
	}
	currency := b.eventCurrency(ev, bi)
	scale := b.scale(currency)
	amount := b.units(bi, p.Long.Total()).Mul(ev.PerUnit).Round(scale).Sub(b.units(bi, p.Short.Total()).Mul(ev.PerUnit).Round(scale))
	// the coupon repays the accrued interest bought with the position; only the rest is income
	repaid := dnum.Zero
	if currency == bi.SettlementCurrency {
		repaid = p.Long.Accrued.Sub(p.Short.Accrued)
	}
	p.Long.Accrued, p.Short.Accrued = dnum.Zero, dnum.Zero
	if ev.PayAtMS > ev.AtMS && !amount.IsZero() {
		r, err := b.receivable(ev.ID, true)
		if err != nil {
			return err
		}
		*r = Receivable{ID: ev.ID, Instrument: bi.ID, Currency: currency, Amount: amount, Accrued: repaid, PayAtMS: ev.PayAtMS}
		c, err := b.cashOf(currency)
		if err != nil {
			return err
		}
		c.Receivable = c.Receivable.Add(amount)
		b.Emit(BookEntry{Instrument: bi.ID, Currency: currency, Price: ev.PerUnit, Receivable: amount})
		return nil
	}
	p.Income = p.Income.Add(amount).Sub(repaid)
	b.Emit(BookEntry{Instrument: bi.ID, Currency: currency, Price: ev.PerUnit, Cash: amount})
	return b.settleCash(res, currency, amount)
}


func (b *Book) applyVenuePosition(ev *BookEvent, bi *BookInst, p *Position) error {
	for _, side := range [2]PosSide{Long, Short} {
		report := ev.Long
		if side == Short {
			report = ev.Short
		}
		sp := p.Side(side)
		if report == nil {
			if sp.Total() != 0 {
				return fmt.Errorf("%w: %s %s is %d steps in the ledger, absent at the venue", ErrPositionMismatch, bi.ID, side, sp.Total())
			}
			continue
		}
		if report.Total < 0 || report.Today < 0 || report.Today > report.Total {
			return errors.New("execution: invalid venue position report")
		}
		if report.Total != sp.Total() {
			return fmt.Errorf("%w: %s %s is %d steps in the ledger, %d at the venue", ErrPositionMismatch, bi.ID, side, sp.Total(), report.Total)
		}
		if !report.TodayKnown {
			continue
		}
		today, yesterday := report.Today, report.Total-report.Today
		if today != sp.Today || yesterday != sp.Yesterday {
			b.Emit(BookEntry{Instrument: bi.ID, Side: side, Today: today - sp.Today, Yesterday: yesterday - sp.Yesterday, Note: "venue position report"})
			sp.Today, sp.Yesterday = today, yesterday
		}
	}
	known := (ev.Long == nil || ev.Long.TodayKnown) && (ev.Short == nil || ev.Short.TodayKnown)
	if known {
		p.BucketsAssumed = false
	}
	if len(b.Pending) == 0 {
		b.Emit(BookEntry{Instrument: bi.ID, Note: "venue position report"})
	}
	return nil
}
