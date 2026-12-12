package execution

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/execution/dnum"
)

// The events of options and bonds on the account store. The Book does the account-level accounting (one
// model for back-tests, the paper venue and the store); these functions attribute its result to the strategy
// lots that hold the instrument.
//
// Attribution rule (every event below): the holders are the strategy lots with a non-zero quantity of the
// instrument when the event applies, plus the quarantined external position (strategy "", whose cash is the
// unassigned balance), in (strategy, lot) order. An amount paid per unit goes to the holders pro rata by
// quantity within each side: each side's total is rounded once to the money scale, each holder takes its
// truncated share and the leftover money units go one each to the largest remainders (earlier holder on a
// tie), see allocate. What the holders do not explain (an internally crossed quantity, a venue total that
// differs from the model) goes to the unassigned balance as "<Kind>Residual". An event that closes a position
// (redemption, expiry close, exercise) is exact per lot: each lot realises its own basis against the event's
// value. Every record is written in the transaction that records the event id, so a restart at any point
// applies each event exactly once.

// ---- coupon ----

// attributeCoupon books a bond coupon on the lots. A coupon paid at once is income of the holders; a coupon
// declared at its record date (PayAtMS after AtMS) stores each holder's share as the receivable attribution
// (rcvattr/<event>), which CouponPay pays to the holders of the record date. Either way the interest bought
// with a lot's quantity is repaid first: it leaves the lot's accrued figure and is not income.
func (s *Store) attributeCoupon(tx *storeTxn, ev BookEvent, inst Instrument, holders []holder, declared *Receivable, res EventResult) error {
	currency := ev.Currency
	if currency == "" {
		currency = inst.SettlementCurrency
	}
	scale := s.moneyScale(inst, currency)
	shares := sideShares(inst, holders, ev.PerUnit, ev.PerUnit.Neg(), scale)
	pending := ev.PayAtMS > ev.AtMS
	var record receivableShares
	if pending && declared != nil && !declared.Amount.IsZero() {
		record = receivableShares{Event: ev.ID, Instrument: inst.ID, Currency: currency}
	}
	rest := dnum.Zero
	if record.Event != "" {
		rest = declared.Amount
	}
	for n := range holders {
		h := &holders[n]
		repaid := h.lot.Accrued
		h.lot.Accrued = dnum.Zero
		if !pending {
			h.lot.Income = h.lot.Income.Add(shares[n]).Sub(repaid)
		}
		if err := s.writeHolder(tx, h); err != nil {
			return err
		}
		if record.Event != "" && !shares[n].IsZero() {
			record.Shares = append(record.Shares, receivableShare{Strategy: h.lot.Strategy, Lot: h.lot.ID, Amount: shares[n], Accrued: repaid})
			rest = rest.Sub(shares[n])
		}
	}
	if record.Event != "" {
		if !rest.IsZero() {
			record.Shares = append(record.Shares, receivableShare{Amount: rest})
		}
		s.extras.Store(extrasPresent)
		if err := (&storeBookBackend{s: s, tx: tx}).write(receivablePrefix+ev.ID, record); err != nil {
			return err
		}
	}
	if err := s.resetActualAccrued(tx, inst, ev.Kind, ev.PayAtMS > ev.AtMS, res, ev); err != nil {
		return err
	}
	if pending {
		return nil
	}
	return s.payShares(tx, ev, currency, holders, shares, res.Cash[currency], false)
}

// resetActualAccrued restates the account's actual bond position after a coupon: its carried interest is
// repaid (and, for a coupon paid at once, its income recorded). The Book holds the authoritative figures.
func (s *Store) resetActualAccrued(tx *storeTxn, inst Instrument, kind EventKind, pending bool, res EventResult, ev BookEvent) error {
	actual, err := s.actualPosition(tx, stripRules(inst))
	if err != nil || !actual.open() {
		return err
	}
	if !pending {
		actual.Income = actual.Income.Add(res.Cash[inst.SettlementCurrency]).Sub(actual.Accrued)
	}
	actual.Accrued = dnum.Zero
	return s.writeRestatedActual(tx, actual)
}

// payCoupon pays a declared coupon to the holders of its record date and adds each lot's net interest income.
func (s *Store) payCoupon(tx *storeTxn, ev BookEvent, res EventResult) error {
	k := &storeBookBackend{s: s, tx: tx}
	var record receivableShares
	found, err := k.read(receivablePrefix+ev.Ref, &record)
	if err != nil {
		return err
	}
	if !found || record.Paid {
		return fmt.Errorf("execution: coupon %q has no unpaid strategy attribution", ev.Ref)
	}
	s.boundMu.RLock()
	inst, bound := s.bound[record.Instrument]
	s.boundMu.RUnlock()
	paid := dnum.Zero
	for _, share := range record.Shares {
		if err := s.addCashIn(tx, record.Currency, share.Strategy, share.Amount); err != nil {
			return err
		}
		if share.Strategy != "" && share.Lot != "" && bound {
			lot, err := s.readLot(tx, share.Strategy, share.Lot, stripRules(inst))
			if err != nil {
				return err
			}
			lot.Income = lot.Income.Add(share.Amount).Sub(share.Accrued)
			if err := s.writeLot(tx, lot); err != nil {
				return err
			}
		}
		if err := s.ledger(tx, LedgerEntry{EventID: ev.ID, Kind: "BookCouponPay", Strategy: share.Strategy, Lot: share.Lot, CashDelta: share.Amount, AtMS: ev.AtMS}); err != nil {
			return err
		}
		paid = paid.Add(share.Amount)
	}
	if !paid.Equal(res.Cash[record.Currency]) {
		return fmt.Errorf("execution: coupon %q attribution (%s) differs from the paid amount (%s)", ev.Ref, paid, res.Cash[record.Currency])
	}
	if bound {
		actual, err := s.actualPosition(tx, stripRules(inst))
		if err != nil {
			return err
		}
		if actual.open() {
			actual.Income = actual.Income.Add(paid)
			if err := s.writeRestatedActual(tx, actual); err != nil {
				return err
			}
		}
	}
	record.Paid = true
	return k.write(receivablePrefix+ev.Ref, record)
}

// ---- redemption and expiry close ----

// closeLots books the end of a position that is cashed out at a price: a bond's redemption (Price per 100 of
// face) or an option closed before physical delivery (ExpiryClose, Price per unit). Each lot realises its own
// basis against the value; the interest bought with a bond lot and not recovered by a coupon is lost with it.
// The cash is the full value (cash-settled instruments).
func (s *Store) closeLots(tx *storeTxn, ev BookEvent, inst Instrument, holders []holder, res EventResult) error {
	currency := inst.SettlementCurrency
	paid := dnum.Zero
	for n := range holders {
		h := &holders[n]
		steps := absSteps(h.old)
		value := inst.Notional(steps, ev.Price)
		realized := inst.pnl(h.long(), h.lot.CostBasis, value).Sub(signed(h.long(), h.lot.Accrued))
		cash := signed(h.long(), value)
		h.lot.SignedSteps, h.lot.CostBasis, h.lot.Accrued = 0, dnum.Zero, dnum.Zero
		h.lot.RealizedPnL = h.lot.RealizedPnL.Add(realized)
		if err := s.writeHolder(tx, h); err != nil {
			return err
		}
		if err := s.addCashIn(tx, currency, h.lot.Strategy, cash); err != nil {
			return err
		}
		if err := s.ledger(tx, LedgerEntry{EventID: ev.ID, Kind: "Book" + string(ev.Kind), Strategy: h.lot.Strategy, Lot: h.lot.ID, QuantityDelta: -h.old, CashDelta: cash, RealizedPnL: realized, AtMS: ev.AtMS}); err != nil {
			return err
		}
		paid = paid.Add(cash)
	}
	if residual := res.Cash[currency].Sub(paid); !residual.IsZero() {
		if err := s.addCashIn(tx, currency, "", residual); err != nil {
			return err
		}
		if err := s.ledger(tx, LedgerEntry{EventID: ev.ID, Kind: "Book" + string(ev.Kind) + "Residual", CashDelta: residual, AtMS: ev.AtMS}); err != nil {
			return err
		}
	}
	after, err := s.txBook(tx).peekPosition(inst.ID)
	if err != nil {
		return err
	}
	return s.restateActual(tx, ev, inst, after, res, "RealAccount"+string(ev.Kind))
}

// ---- exercise and assignment ----

// delivery lot of a strategy: the underlying position an exercise or assignment gives it. One lot per
// (option, strategy), so a restart or a second option on the same underlying never mixes deliveries.
func deliveryLotID(option string) VirtualLotID { return VirtualLotID("delivery:" + option) }

// exerciseLots books the exercise of a long option (early, American) or the exercise / assignment at expiry of
// a physically delivered one on the lots. The option leg of each lot closes at its intrinsic value (profit
// against its premium, no cash); the underlying goes to the strategy's delivery lot at the strike, paid or
// received in cash, and is opened at the fixing price like the Book does. A quantity that is not a whole number
// of underlying steps for some lot, or an external holder, is ErrExerciseNotPossible: nothing is booked and the
// host closes the position instead (ExpiryClose).
func (s *Store) exerciseLots(tx *storeTxn, ev BookEvent, inst Instrument, holders []holder, res EventResult) error {
	opt := inst.Option
	atExpiry := ev.AtMS >= opt.ExpiryMS
	payoff := inst.OptionPayoff(ev.Price)
	s.boundMu.RLock()
	under, ok := s.bound[opt.UnderlyingID]
	s.boundMu.RUnlock()
	if payoff.IsPositive() && !ok {
		return fmt.Errorf("%w: %s: the underlying %s is not bound", ErrExerciseNotPossible, inst.ID, opt.UnderlyingID)
	}
	closed := make([]int64, len(holders))
	var longs []int
	var weights []int64
	for n := range holders {
		switch {
		case holders[n].long() || atExpiry:
			closed[n] = absSteps(holders[n].old)
			if holders[n].long() && !atExpiry && ev.Steps > 0 {
				longs, weights = append(longs, n), append(weights, closed[n])
			}
		default:
			closed[n] = 0
		}
	}
	if !atExpiry && ev.Steps > 0 {
		for k, share := range allocate(dnum.NewFromInt(ev.Steps), weights, 0) {
			closed[longs[k]] = share.IntPart()
		}
	}
	call := opt.Right == "call"
	currency := inst.SettlementCurrency
	type delivery struct {
		steps int64
		buy   bool
	}
	deliveries := make([]delivery, len(holders))
	if payoff.IsPositive() {
		for n := range holders {
			if closed[n] == 0 {
				continue
			}
			if holders[n].external {
				return fmt.Errorf("%w: %s: the external position cannot take delivery", ErrExerciseNotPossible, inst.ID)
			}
			units := dnum.NewFromInt(closed[n]).Mul(inst.QuantityStep).Mul(inst.ContractSize).Div(under.ContractSize)
			usteps := units.Div(under.QuantityStep)
			if !usteps.Equal(usteps.Floor()) || !usteps.IsPositive() {
				return fmt.Errorf("%w: %s: %d option steps of lot %s/%s are %s underlying steps, not a whole number", ErrExerciseNotPossible, inst.ID, closed[n], holders[n].lot.Strategy, holders[n].lot.ID, usteps)
			}
			deliveries[n] = delivery{steps: usteps.IntPart(), buy: call == holders[n].long()}
		}
	}
	strike := dnum.Zero
	paid := dnum.Zero
	for n := range holders {
		h := &holders[n]
		if closed[n] == 0 {
			continue
		}
		basis := partOf(h.lot.CostBasis, closed[n], absSteps(h.old), inst.MoneyScale)
		value := inst.Notional(closed[n], payoff)
		realized := inst.pnl(h.long(), basis, value)
		if h.long() {
			h.lot.SignedSteps -= closed[n]
		} else {
			h.lot.SignedSteps += closed[n]
		}
		h.lot.CostBasis = h.lot.CostBasis.Sub(basis)
		if h.lot.SignedSteps == 0 {
			h.lot.CostBasis = dnum.Zero
		}
		h.lot.RealizedPnL = h.lot.RealizedPnL.Add(realized)
		if err := s.writeHolder(tx, h); err != nil {
			return err
		}
		note := "BookExercise"
		if !h.long() {
			note = "BookAssignment"
		}
		if err := s.ledger(tx, LedgerEntry{EventID: ev.ID, Kind: note, Strategy: h.lot.Strategy, Lot: h.lot.ID, QuantityDelta: h.old - h.lot.SignedSteps, RealizedPnL: realized, AtMS: ev.AtMS}); err != nil {
			return err
		}
		d := deliveries[n]
		if d.steps == 0 {
			continue
		}
		strikeCash := under.Notional(d.steps, opt.Strike)
		fixing := under.Notional(d.steps, ev.Price)
		dl, err := s.readLot(tx, h.lot.Strategy, deliveryLotID(inst.ID), under)
		if err != nil {
			return err
		}
		side, cash := Sell, strikeCash
		if d.buy {
			side, cash = Buy, strikeCash.Neg()
		}
		if _, err := updateLot(&dl, side, EntryIntent, d.steps, fixing, dnum.Zero); err != nil {
			return fmt.Errorf("%w: %s: %v", ErrExerciseNotPossible, inst.ID, err)
		}
		if err := s.writeLot(tx, dl); err != nil {
			return err
		}
		if err := s.addCashIn(tx, currency, h.lot.Strategy, cash); err != nil {
			return err
		}
		if err := s.ledger(tx, LedgerEntry{EventID: ev.ID, Kind: "BookDelivery", Strategy: h.lot.Strategy, Lot: dl.ID, QuantityDelta: signedSteps(side, d.steps), CashDelta: cash, AtMS: ev.AtMS}); err != nil {
			return err
		}
		strike = strike.Add(strikeCash)
		paid = paid.Add(cash)
	}
	if residual := res.Cash[currency].Sub(paid); !residual.IsZero() {
		if err := s.addCashIn(tx, currency, "", residual); err != nil {
			return err
		}
		if err := s.ledger(tx, LedgerEntry{EventID: ev.ID, Kind: "BookExerciseResidual", CashDelta: residual, AtMS: ev.AtMS}); err != nil {
			return err
		}
	}
	b := s.txBook(tx)
	after, err := b.peekPosition(inst.ID)
	if err != nil {
		return err
	}
	if err := s.restateActual(tx, ev, inst, after, res, "RealAccountExercise"); err != nil {
		return err
	}
	if !ok {
		return nil
	}
	afterUnder, err := b.peekPosition(under.ID)
	if err != nil {
		return err
	}
	return s.restateActual(tx, ev, under, afterUnder, EventResult{}, "RealAccountDelivery")
}

func signedSteps(side OrderSide, steps int64) int64 {
	if side == Sell {
		return -steps
	}
	return steps
}

// ---- closed positions ----

// bookClosed reports a dated instrument (option, bond, dated contract) whose Book position was closed by a
// terminal event (redemption, expiry close, exercise): its life is over and it accepts no new activity.
func (s *Store) bookClosed(tx *storeTxn, inst Instrument) (bool, error) {
	if !inst.IsOption() && inst.Bond == nil && !inst.IsDated() {
		return false, nil
	}
	p, err := (&storeBookBackend{s: s, tx: tx}).loadPosition(inst.ID)
	return p != nil && p.Closed, err
}

func (s *Store) rejectBookClosed(tx *storeTxn, inst Instrument) error {
	closed, err := s.bookClosed(tx, inst)
	if err != nil {
		return err
	}
	if closed {
		return fmt.Errorf("execution: %s has been settled and cannot accept new position activity", inst.ID)
	}
	return nil
}

// ---- short option admission ----

// setMarkQuote registers the quote provider of an account instrument: the admission of a short option reads
// the underlying's price from it (the margin model is applied to it).
func (s *Store) setMarkQuote(id string, quote func(context.Context, string, int64) (VisibleQuote, error)) {
	s.boundMu.Lock()
	if s.quotes == nil {
		s.quotes = map[string]func(context.Context, string, int64) (VisibleQuote, error){}
	}
	if _, ok := s.quotes[id]; !ok {
		s.quotes[id] = quote
	}
	s.boundMu.Unlock()
}

func (s *Store) markOf(ctx context.Context, id string, nowMS int64) (dnum.Dec, bool) {
	s.boundMu.RLock()
	quote := s.quotes[id]
	s.boundMu.RUnlock()
	if quote == nil {
		return dnum.Zero, false
	}
	q, err := quote(ctx, id, nowMS)
	if err != nil || !q.Bid.IsPositive() || q.Ask.LessThan(q.Bid) {
		return dnum.Zero, false
	}
	return q.Bid.Add(q.Ask).Div(dnum.NewFromInt(2)), true
}

// admitShortOption gates an order that writes an option: the margin is the venue's amount, else the rule
// set's option margin model applied to the underlying's price (the Book's shortOptionMargin, so the account
// and the in-memory ledger agree). Neither is RejectNoMarginModel, an unknown underlying price
// RejectUnderlyingUnavailable, and cash that does not cover the margin net of the premium received
// RejectInsufficientFunds. Closing a long option is not an opening order and is not gated.
func (s *Store) admitShortOption(ctx context.Context, tx *storeTxn, order OrderIntent, nowMS int64) error {
	inst := order.Instrument
	if !inst.IsOption() || order.Side != Sell || order.ReduceOnly || inst.Option == nil {
		return nil
	}
	bound, err := s.boundInstrument(inst)
	if err != nil {
		bound = inst
	}
	reject := func(code string) error { return &OrderRejection{Instrument: inst.ID, Code: code} }
	if bound.Rules == nil {
		if inst.Option.StressBounded() {
			return nil // a declared research stress bound is the collateral (Instrument.Collateral)
		}
		return reject(RejectNoMarginModel)
	}
	m := bound.Rules.Margin()
	venueAmount := m.Mode != "cash" && (m.AmountShort > 0 || m.Amount > 0)
	if !venueAmount && !m.Option.Known() {
		if inst.Option.StressBounded() {
			return nil
		}
		return reject(RejectNoMarginModel)
	}
	under := dnum.Zero
	if !venueAmount {
		var ok bool
		if under, ok = s.markOf(ctx, inst.Option.UnderlyingID, nowMS); !ok {
			return reject(RejectUnderlyingUnavailable)
		}
	}
	b, bi, err := s.txBookFor(tx, bound)
	if err != nil {
		return err
	}
	margin, known := bi.shortOptionMargin(order.Steps, order.Observation.Price, under)
	if !known {
		return reject(RejectNoMarginModel)
	}
	premium := bound.Notional(order.Steps, order.Observation.Price)
	need := dnum.Max(margin.Sub(premium), dnum.Zero)
	if c, ok := b.cash[bound.SettlementCurrency]; (!ok && b.backend != nil) || ok {
		power := dnum.Zero
		if ok {
			power = c.BuyingPower(bound.settlement().CashReuse)
		} else if loaded, lerr := b.backend.loadCash(bound.SettlementCurrency); lerr == nil && loaded != nil {
			power = loaded.BuyingPower(bound.settlement().CashReuse)
		}
		if need.GreaterThan(power) {
			return reject(RejectInsufficientFunds)
		}
	}
	return nil
}
