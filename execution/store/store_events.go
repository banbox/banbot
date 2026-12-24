package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

// ErrWorkingState marks a corporate action refused because the instrument still has working state the
// owner cannot restate. errors.Is matches every *WorkingStateError.
var ErrWorkingState = errors.New("execution: working orders block the corporate action")

// WorkingStateError lists what blocks a split or rights issue: orders that reached the venue and are not
// final, and pending-book lots with a live entry, exit or native protection. A venue cancels or restates
// its own working orders at a corporate action; the host resolves them (cancel and recover) and applies the
// event again.
type WorkingStateError struct {
	Instrument string
	Orders     []string // real order ids
	Pending    []string // "strategy/lot" of pending-book definitions
}

func (e *WorkingStateError) Error() string {
	return fmt.Sprintf("execution: working orders block the corporate action (%s: orders %v, pending %v)", e.Instrument, e.Orders, e.Pending)
}

func (e *WorkingStateError) Is(target error) bool { return target == ErrWorkingState }

// ApplyBookEvent books a ledger event on the account, atomically with its strategy attribution and
// idempotently by ev.ID like every other store event. A failed event leaves no trace.
//
//   - RollDay, VenuePosition: the Book only.
//   - MarkToMarket: the variation is realised per strategy lot, whose basis moves to the settlement price.
//   - Funding: delegates to ApplyFunding (Rate × notional at Price per lot; Amount, when given, is the
//     venue's authoritative total and the difference goes to the unassigned balance).
//   - Swap: cash is attributed to the lots holding the instrument, pro rata by quantity within each side with
//     a deterministic remainder; what the lots do not explain goes to the unassigned balance.
//   - Coupon, CouponPay: a coupon booked at its pay date is attributed like Swap; one declared at its record
//     date (PayAtMS later) records each holder's share and accrued interest, and CouponPay pays them
//     (store_optbond.go).
//   - Redeem, ExpiryClose, Exercise: closing events, exact per lot; Exercise delivers the underlying at the
//     strike to the strategies' delivery lots and returns ErrExerciseNotPossible when it cannot.
//   - Dividend: the same attribution is recorded as each strategy's receivable at the ex-date; DividendPay
//     pays those shares, whatever the lots did in between.
//   - Split, Rights: every lot of the instrument is restated (see restateSplit, restateRights). Refused with
//     a *WorkingStateError while the instrument has working orders.
//   - Expiry, Delist: delegate to ApplyTerminalSettlement (ApplyOptionExpiry for an option). Physical
//     delivery is an *UnsupportedError.
//   - Convert: unassigned cash of both currencies. Deposit, Withdraw: unassigned cash of a currency other
//     than the settlement domain; in the settlement domain they are an *UnsupportedError (ApplyCashEvent
//     carries the freeze and attribution rules of external cash).
//
// Cash lands in the currency the event pays it in; nothing is converted.
func (s *Store) ApplyBookEvent(ctx context.Context, ev ledger.BookEvent) (bool, error) {
	if !ledger.CanonicalID(ev.ID) || ev.AtMS < 0 {
		return false, errors.New("execution: ledger event needs an identity and a non-negative time")
	}
	switch ev.Kind {
	case ledger.EventCoupon, ledger.EventCouponPay, ledger.EventRedeem, ledger.EventExpiryClose, ledger.EventExercise:
	case ledger.EventRollDay, ledger.EventMarkToMarket, ledger.EventSwap, ledger.EventDividend, ledger.EventDividendPay, ledger.EventVenuePosition, ledger.EventConvert, ledger.EventSplit, ledger.EventRights:
	case ledger.EventExpiry, ledger.EventDelist:
		return s.applyTerminalEvent(ctx, ev)
	case ledger.EventFunding:
		return s.applyFundingEvent(ctx, ev)
	case ledger.EventDeposit, ledger.EventWithdraw:
		if ev.Currency == s.Key.SettlementDomain {
			return false, ledger.Unsupported(string(ev.Kind)+" of settlement-domain cash as a book event on a store account (use ApplyCashEvent)", "")
		}
	default:
		return false, ledger.Unsupported(string(ev.Kind)+" as a book event on a store account", ev.Instrument)
	}
	body, err := ledger.Payload(ev)
	if err != nil {
		return false, err
	}
	applied := false
	err = s.Commit(ctx, func(tx *StoreTxn) error {
		var err error
		applied, err = s.applyBookEventTx(ctx, tx, &ev, body)
		return err
	})
	return applied, err
}

// applyBookEventTx books one book event in the transaction and reports whether it was new: the bound
// instrument and its holders are resolved, the Book applies the event, and the per-kind attribution posts
// the result to the lots and the account record.
func (s *Store) applyBookEventTx(ctx context.Context, tx *StoreTxn, ev *ledger.BookEvent, body string) (bool, error) {
	var inst ledger.Instrument
	if ev.Instrument != "" {
		s.boundMu.RLock()
		known, ok := s.bound[ev.Instrument]
		s.boundMu.RUnlock()
		if !ok {
			return false, fmt.Errorf("%w: %s (BindInstruments first)", ledger.ErrUnknownInstrument, ev.Instrument)
		}
		inst = known
	}
	restates := ev.Kind == ledger.EventSplit || ev.Kind == ledger.EventRights || ev.Kind == ledger.EventRedeem || ev.Kind == ledger.EventExpiryClose || ev.Kind == ledger.EventExercise
	if restates {
		// Retiring unsent orders records its own events, so it precedes this one. A replay skips it.
		_, _, err := tx.Repo.Event(ev.ID)
		if errors.Is(err, sql.ErrNoRows) {
			err = s.clearWorkingOrders(ctx, tx, inst, ev.Kind == ledger.EventSplit || ev.Kind == ledger.EventRights)
		}
		if err != nil {
			return false, err
		}
	}
	fresh, err := s.RecordEvent(tx, ev.ID, "Book"+string(ev.Kind), body)
	if err != nil || !fresh {
		return false, err
	}
	tx.bk.eventAt = ev.AtMS
	b := s.txBook(tx)
	holders, before, err := s.bookEventHolders(tx, b, ev, inst)
	if err != nil {
		return false, err
	}
	var res ledger.EventResult
	var receivable ledger.Receivable
	declaredOK, err := s.bookEventApply(tx, b, ev, &res, &receivable)
	if err != nil {
		return false, err
	}
	var declared *ledger.Receivable
	if declaredOK {
		declared = &receivable
	}
	if err := s.attributeBookEvent(tx, ev, inst, holders, before, declared, res); err != nil {
		return false, err
	}
	// the Book has posted every currency already; the account record follows for the settlement domain
	domain := res.Cash[s.Key.SettlementDomain]
	tx.bk.cash, tx.bk.cashFx = domain, nil
	if err := s.CommitAccountEvent(tx, ev.ID, domain, nil); err != nil {
		return false, err
	}
	return true, nil
}

// bookEventHolders registers the event's instrument (and an exercised option's underlying) in the Book and
// returns the lot holders and the position before the event. A venue position event reads neither.
func (s *Store) bookEventHolders(tx *StoreTxn, b *ledger.Book, ev *ledger.BookEvent, inst ledger.Instrument) ([]holder, ledger.Position, error) {
	var holders []holder
	var before ledger.Position
	if ev.Instrument == "" {
		return holders, before, nil
	}
	if _, _, err := s.txBookFor(tx, inst); err != nil {
		return nil, before, err
	}
	if ev.Kind == ledger.EventExercise && inst.IsOption() && inst.Option != nil {
		// the exercise delivers the underlying: it is registered in the Book when the account knows it
		s.boundMu.RLock()
		under, known := s.bound[inst.Option.UnderlyingID]
		s.boundMu.RUnlock()
		if known {
			if _, _, err := s.txBookFor(tx, under); err != nil {
				return nil, before, err
			}
		}
	}
	if ev.Kind != ledger.EventVenuePosition {
		var err error
		if before, err = b.PeekPosition(inst.ID); err != nil {
			return nil, before, err
		}
		if holders, err = s.holders(tx, inst, before); err != nil {
			return nil, before, err
		}
	}
	return holders, before, nil
}

// bookEventApply applies the event to the Book in its own savepoint, flushes the Book's postings to the
// store. A dividend or coupon copies the receivable it declared into declared and reports true.
func (s *Store) bookEventApply(tx *StoreTxn, b *ledger.Book, ev *ledger.BookEvent, res *ledger.EventResult, declared *ledger.Receivable) (bool, error) {
	b.Begin(ev.ID, string(ev.Kind), ev.AtMS)
	if err := b.ApplyInto(ev, res); err != nil {
		b.Rollback()
		return false, err
	}
	b.Commit()
	has := false
	if ev.Kind == ledger.EventDividend || ev.Kind == ledger.EventCoupon {
		if r := b.Recv[ev.ID]; r != nil {
			*declared, has = *r, true
		}
	}
	return has, s.bookFlush(tx)
}

// attributeBookEvent posts the Book's result of the event to the lots and the strategy cash by kind.
func (s *Store) attributeBookEvent(tx *StoreTxn, ev *ledger.BookEvent, inst ledger.Instrument, holders []holder, before ledger.Position, declared *ledger.Receivable, res ledger.EventResult) error {
	var err error
	switch ev.Kind {
	case ledger.EventMarkToMarket:
		err = s.markLots(tx, *ev, inst, holders, res.Cash[inst.SettlementCurrency])
	case ledger.EventSwap:
		err = s.attributeIncome(tx, *ev, inst, holders, res)
	case ledger.EventCoupon:
		err = s.attributeCoupon(tx, *ev, inst, holders, declared, res)
	case ledger.EventCouponPay:
		err = s.payCoupon(tx, *ev, res)
	case ledger.EventRedeem, ledger.EventExpiryClose:
		err = s.closeLots(tx, *ev, inst, holders, res)
	case ledger.EventExercise:
		err = s.exerciseLots(tx, *ev, inst, holders, res)
	case ledger.EventDividend:
		err = s.declareDividend(tx, *ev, inst, holders, declared)
	case ledger.EventDividendPay:
		err = s.payDividend(tx, *ev, res)
	case ledger.EventSplit:
		err = s.restateSplit(tx, *ev, inst, holders, before, res)
	case ledger.EventRights:
		err = s.restateRights(tx, *ev, inst, holders, res)
	case ledger.EventConvert, ledger.EventDeposit, ledger.EventWithdraw:
		for _, currency := range ledger.SortedKeys(res.Cash) {
			if err = s.addCashIn(tx, currency, "", res.Cash[currency]); err != nil {
				break
			}
			if err = s.Ledger(tx, ledger.LedgerEntry{EventID: ev.ID, Kind: "Book" + string(ev.Kind), CashDelta: res.Cash[currency], AtMS: ev.AtMS}); err != nil {
				break
			}
		}
	}
	return err
}

// applyTerminalEvent settles an expiry or delisting through the terminal-settlement path, which closes the
// strategy lots with the account position.
func (s *Store) applyTerminalEvent(ctx context.Context, ev ledger.BookEvent) (bool, error) {
	s.boundMu.RLock()
	inst, ok := s.bound[ev.Instrument]
	s.boundMu.RUnlock()
	if !ok {
		return false, fmt.Errorf("%w: %s (BindInstruments first)", ledger.ErrUnknownInstrument, ev.Instrument)
	}
	if ev.Price.IsNegative() || ev.AtMS <= 0 {
		return false, errors.New("execution: settlement needs a non-negative price and a time")
	}
	if ev.Kind == ledger.EventExpiry {
		if !inst.IsDated() {
			return false, fmt.Errorf("%w: %s has no expiry", ledger.ErrNotApplicable, inst.ID)
		}
		if inst.ExpiryMS > 0 && ev.AtMS < inst.ExpiryMS {
			return false, errors.New("execution: expiry settlement before the contract's expiry")
		}
		if inst.Settlement().Delivery == "physical" {
			return false, ledger.Unsupported("physical delivery at expiry", inst.ID)
		}
		if inst.IsOption() {
			return s.ApplyOptionExpiry(ctx, OptionExpiry{Instrument: StripRules(inst), Fixing: ev.Price, FixingAtMS: inst.Option.ExpiryMS, PublishedMS: ev.AtMS, AtMS: ev.AtMS})
		}
		if !ev.Price.IsPositive() {
			return false, errors.New("execution: expiry needs a final settlement price")
		}
	} else if inst.IsOption() {
		return false, ledger.Unsupported("delisting of an option (settle it with Expiry)", inst.ID)
	}
	return s.ApplyTerminalSettlement(ctx, TerminalSettlement{Source: "book-event", SourceVersion: ev.ID, Instrument: StripRules(inst),
		CashValue: ev.Price, EventMS: ev.AtMS, PublishedMS: ev.AtMS, ReceivedMS: ev.AtMS, AtMS: ev.AtMS})
}

func (s *Store) applyFundingEvent(ctx context.Context, ev ledger.BookEvent) (bool, error) {
	s.boundMu.RLock()
	inst, ok := s.bound[ev.Instrument]
	s.boundMu.RUnlock()
	if !ok {
		return false, fmt.Errorf("%w: %s (BindInstruments first)", ledger.ErrUnknownInstrument, ev.Instrument)
	}
	if !inst.HasPerpetualFunding() {
		return false, fmt.Errorf("%w: %s has no funding", ledger.ErrNotApplicable, inst.ID)
	}
	return s.ApplyFunding(ctx, FundingSettlement{ID: ev.ID, Instrument: StripRules(inst), Mark: ev.Price, Rate: ev.Rate,
		AccountAmount: ev.Amount, Modelled: ev.Amount.IsZero(), AtMS: ev.AtMS})
}

// bookTerminal cashes out both sides of a two-sided position in the Book at price and returns the realised
// profit, which is also the cash paid for a contract.
func (s *Store) bookTerminal(tx *StoreTxn, inst ledger.Instrument, price dnum.Dec, atMS int64) (dnum.Dec, error) {
	b, bi, err := s.txBookFor(tx, inst)
	if err != nil {
		return dnum.Zero, err
	}
	ev := ledger.BookEvent{ID: tx.bk.event, Kind: ledger.EventDelist, Instrument: bi.ID, Price: price, AtMS: atMS}
	var res ledger.EventResult
	tx.bk.eventAt = atMS
	b.Begin(tx.bk.event, string(ledger.EventDelist), atMS)
	if err := b.ApplyInto(&ev, &res); err != nil {
		b.Rollback()
		return dnum.Zero, err
	}
	b.Commit()
	tx.bk.posted(s.Key.SettlementDomain, bi.SettlementCurrency, res.Cash[bi.SettlementCurrency])
	tx.bk.markSynced(bi.ID)
	return res.Cash[bi.SettlementCurrency], s.bookFlush(tx)
}

// ---- holders ----

// holder is one owner of an instrument's quantity: a strategy lot, or the quarantined external position
// (strategy "", whose cash is the unassigned balance).
type holder struct {
	lot      ledger.VirtualLot
	external bool
	old      int64 // signed steps before the event
}

func (h *holder) long() bool { return h.old > 0 }

// holders lists the lots of an instrument in a stable order (strategy, lot; the external position last)
// and checks that they add up to the account's position.
func (s *Store) holders(tx *StoreTxn, inst ledger.Instrument, position ledger.Position) ([]holder, error) {
	lots, err := decodeLots(tx.Repo.ActiveLots())
	if err != nil {
		return nil, err
	}
	var out []holder
	net := int64(0)
	for _, lot := range lots {
		if lot.Instrument.ID == inst.ID && lot.SignedSteps != 0 {
			out = append(out, holder{lot: lot, old: lot.SignedSteps})
			net += lot.SignedSteps
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].lot.Strategy != out[j].lot.Strategy {
			return out[i].lot.Strategy < out[j].lot.Strategy
		}
		return out[i].lot.ID < out[j].lot.ID
	})
	body, err := tx.Repo.ExternalPosition(inst.ID)
	if err == nil {
		var external ledger.VirtualLot
		if err := json.Unmarshal([]byte(body), &external); err != nil {
			return nil, err
		}
		if external.SignedSteps != 0 {
			out = append(out, holder{lot: external, external: true, old: external.SignedSteps})
			net += external.SignedSteps
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if net != position.Net() {
		return nil, fmt.Errorf("execution: attributed (%d) and actual (%d) quantities of %s do not reconcile", net, position.Net(), inst.ID)
	}
	return out, nil
}

func (s *Store) writeHolder(tx *StoreTxn, h *holder) error {
	if !h.external {
		return s.WriteLot(tx, h.lot)
	}
	body, err := ledger.Payload(h.lot)
	if err != nil {
		return err
	}
	err = tx.Repo.PutExternalPosition(h.lot.Instrument.ID, h.lot.SignedSteps, body)
	return err
}

// allocate splits total over weights: each share is total × weight / Σweights truncated at scale, and the
// units left over go one each to the largest remainders (the earlier holder on a tie). The shares always
// sum to total.
func allocate(total dnum.Dec, weights []int64, scale int32) []dnum.Dec {
	out := make([]dnum.Dec, len(weights))
	var sum int64
	for _, w := range weights {
		sum += w
	}
	if sum == 0 || total.IsZero() {
		return out
	}
	unit := dnum.New(1, -scale)
	if total.IsNegative() {
		unit = unit.Neg()
	}
	rems := make([]dnum.Dec, len(weights))
	left := total
	for n, w := range weights {
		out[n], rems[n] = total.Mul(dnum.NewFromInt(w)).QuoRem(dnum.NewFromInt(sum), scale)
		rems[n] = rems[n].Abs()
		left = left.Sub(out[n])
	}
	order := make([]int, len(weights))
	for n := range order {
		order[n] = n
	}
	sort.SliceStable(order, func(i, j int) bool { return rems[order[i]].GreaterThan(rems[order[j]]) })
	for _, n := range order {
		if left.Abs().LessThan(unit.Abs()) {
			break
		}
		out[n], left = out[n].Add(unit), left.Sub(unit)
	}
	// total itself may be finer than the scale: the first holder keeps that fraction of a unit
	if !left.IsZero() && len(order) > 0 {
		out[order[0]] = out[order[0]].Add(left)
	}
	return out
}

// sideShares attributes an amount paid per held unit: longs share perLong × their quantity, shorts
// perShort × theirs, each side rounded once at scale and split by allocate.
func sideShares(inst ledger.Instrument, holders []holder, perLong, perShort dnum.Dec, scale int32) []dnum.Dec {
	out := make([]dnum.Dec, len(holders))
	for _, long := range [2]bool{true, false} {
		per := perShort
		if long {
			per = perLong
		}
		var index []int
		var weights []int64
		var steps int64
		for n := range holders {
			if holders[n].long() == long {
				index, weights = append(index, n), append(weights, ledger.AbsSteps(holders[n].old))
				steps += ledger.AbsSteps(holders[n].old)
			}
		}
		total := dnum.NewFromInt(steps).Mul(inst.QuantityStep).Mul(per).Round(scale)
		for k, share := range allocate(total, weights, scale) {
			out[index[k]] = share
		}
	}
	return out
}

func (s *Store) moneyScale(inst ledger.Instrument, currency string) int32 {
	if currency == inst.SettlementCurrency {
		return inst.MoneyScale
	}
	s.boundMu.RLock()
	defer s.boundMu.RUnlock()
	// descriptors of one currency may keep different persisted scales: the finest one is deterministic and never
	// rounds an amount coarser than any of them
	scale, found := int32(0), false
	for _, other := range s.bound {
		if other.SettlementCurrency == currency {
			scale, found = max(scale, other.MoneyScale), true
		}
	}
	if found {
		return scale
	}
	return 8
}

// ---- daily mark ----

// markLots realises a daily mark in the strategy attribution: every lot of the instrument books its
// variation to its strategy's cash and takes the settlement price as its basis, as the actual position does.
func (s *Store) markLots(tx *StoreTxn, ev ledger.BookEvent, inst ledger.Instrument, holders []holder, accountDelta dnum.Dec) error {
	currency := inst.SettlementCurrency
	attributed := dnum.Zero
	for n := range holders {
		h := &holders[n]
		variation := h.lot.Unrealized(ev.Price)
		h.lot.CostBasis = h.lot.Instrument.Notional(ledger.AbsSteps(h.lot.SignedSteps), ev.Price)
		h.lot.RealizedPnL = h.lot.RealizedPnL.Add(variation)
		if err := s.writeHolder(tx, h); err != nil {
			return err
		}
		if err := s.addCashIn(tx, currency, h.lot.Strategy, variation); err != nil {
			return err
		}
		if err := s.Ledger(tx, ledger.LedgerEntry{EventID: ev.ID, Kind: "BookMarkToMarket", Strategy: h.lot.Strategy, Lot: h.lot.ID, CashDelta: variation, RealizedPnL: variation, AtMS: ev.AtMS}); err != nil {
			return err
		}
		attributed = attributed.Add(variation)
	}
	actual, err := s.ActualPosition(tx, StripRules(inst))
	if err != nil {
		return err
	}
	if actual.Open() {
		if actual.Sides == nil {
			actual.CostBasis = actual.Instrument.Notional(ledger.AbsSteps(actual.SignedSteps), ev.Price)
		}
		actual.RealizedPnL = actual.RealizedPnL.Add(accountDelta)
		if err := s.writeRestatedActual(tx, actual); err != nil {
			return err
		}
	}
	if err := s.reclassifyIn(tx, currency, ev.ID, attributed.Sub(accountDelta), ev.AtMS); err != nil {
		return err
	}
	return s.Ledger(tx, ledger.LedgerEntry{EventID: ev.ID, Kind: "RealAccountMarkToMarket", CashDelta: accountDelta, RealizedPnL: accountDelta, AtMS: ev.AtMS})
}

// writeRestatedActual stores an actual position the Book has already been updated for by a ledger event.
func (s *Store) writeRestatedActual(tx *StoreTxn, actual ledger.VirtualLot) error {
	tx.bk.markSynced(actual.Instrument.ID)
	return s.WriteActual(tx, actual)
}

// ---- swap, coupon, dividend ----

func (s *Store) attributeIncome(tx *StoreTxn, ev ledger.BookEvent, inst ledger.Instrument, holders []holder, res ledger.EventResult) error {
	currency := ev.Currency
	if currency == "" {
		currency = inst.SettlementCurrency
	}
	scale := s.moneyScale(inst, currency)
	account := res.Cash[currency]
	var shares []dnum.Dec
	switch {
	case ev.Kind == ledger.EventSwap && !ev.Amount.IsZero():
		// the venue's own total: by quantity, whichever side
		weights := make([]int64, len(holders))
		for n := range holders {
			weights[n] = ledger.AbsSteps(holders[n].old)
		}
		shares = allocate(account, weights, scale)
	case ev.Kind == ledger.EventSwap:
		shares = sideShares(inst, holders, ev.PerUnit, ev.PerUnitShort, scale)
	default:
		shares = sideShares(inst, holders, ev.PerUnit, ev.PerUnit.Neg(), scale)
	}
	return s.payShares(tx, ev, currency, holders, shares, account, ev.Kind == ledger.EventSwap && currency == inst.SettlementCurrency)
}

// payShares credits each holder's share and posts what the holders do not explain (an internally crossed
// quantity, a venue total that differs from the model) to the unassigned balance.
func (s *Store) payShares(tx *StoreTxn, ev ledger.BookEvent, currency string, holders []holder, shares []dnum.Dec, account dnum.Dec, funding bool) error {
	kind := "Book" + string(ev.Kind)
	paid := dnum.Zero
	for n := range holders {
		h, share := &holders[n], shares[n]
		if share.IsZero() {
			continue
		}
		if funding {
			h.lot.Funding = h.lot.Funding.Add(share)
			if err := s.writeHolder(tx, h); err != nil {
				return err
			}
			if err := s.addStrategyTotalsIn(tx, currency, h.lot.Strategy, dnum.Zero, share); err != nil {
				return err
			}
		}
		if err := s.addCashIn(tx, currency, h.lot.Strategy, share); err != nil {
			return err
		}
		if err := s.Ledger(tx, ledger.LedgerEntry{EventID: ev.ID, Kind: kind, Strategy: h.lot.Strategy, Lot: h.lot.ID, CashDelta: share, AtMS: ev.AtMS}); err != nil {
			return err
		}
		paid = paid.Add(share)
	}
	if residual := account.Sub(paid); !residual.IsZero() {
		if err := s.addCashIn(tx, currency, "", residual); err != nil {
			return err
		}
		if err := s.Ledger(tx, ledger.LedgerEntry{EventID: ev.ID, Kind: kind + "Residual", CashDelta: residual, AtMS: ev.AtMS}); err != nil {
			return err
		}
	}
	return nil
}

type receivableShare struct {
	Strategy ledger.StrategyID   `json:",omitempty"`
	Lot      ledger.VirtualLotID `json:",omitempty"`
	Amount   dnum.Dec
	// Accrued is the interest bought with the lot's bonds that a coupon repays (not income).
	Accrued dnum.Dec `json:",omitzero"`
}

// receivableShares is the attribution of a declared, unpaid amount (rcvattr/<event>).
type receivableShares struct {
	Event      string
	Instrument string
	Currency   string
	Shares     []receivableShare
	Paid       bool `json:",omitempty"`
}

func (s *Store) declareDividend(tx *StoreTxn, ev ledger.BookEvent, inst ledger.Instrument, holders []holder, declared *ledger.Receivable) error {
	if declared == nil || declared.Amount.IsZero() {
		return nil
	}
	scale := s.moneyScale(inst, declared.Currency)
	shares := sideShares(inst, holders, ev.PerUnit.Mul(dnum.NewFromInt(1).Sub(ev.TaxRate)), ev.PerUnit.Neg(), scale)
	record := receivableShares{Event: ev.ID, Instrument: inst.ID, Currency: declared.Currency}
	rest := declared.Amount
	for n := range holders {
		if shares[n].IsZero() {
			continue
		}
		record.Shares = append(record.Shares, receivableShare{Strategy: holders[n].lot.Strategy, Lot: holders[n].lot.ID, Amount: shares[n]})
		rest = rest.Sub(shares[n])
	}
	if !rest.IsZero() {
		record.Shares = append(record.Shares, receivableShare{Amount: rest})
	}
	s.extras.Store(extrasPresent)
	return (&storeBookBackend{s: s, tx: tx}).write(receivablePrefix+ev.ID, record)
}

func (s *Store) payDividend(tx *StoreTxn, ev ledger.BookEvent, res ledger.EventResult) error {
	k := &storeBookBackend{s: s, tx: tx}
	var record receivableShares
	found, err := k.read(receivablePrefix+ev.Ref, &record)
	if err != nil {
		return err
	}
	if !found || record.Paid {
		return fmt.Errorf("execution: dividend %q has no unpaid strategy attribution", ev.Ref)
	}
	paid := dnum.Zero
	for _, share := range record.Shares {
		if err := s.addCashIn(tx, record.Currency, share.Strategy, share.Amount); err != nil {
			return err
		}
		if err := s.Ledger(tx, ledger.LedgerEntry{EventID: ev.ID, Kind: "BookDividendPay", Strategy: share.Strategy, Lot: share.Lot, CashDelta: share.Amount, AtMS: ev.AtMS}); err != nil {
			return err
		}
		paid = paid.Add(share.Amount)
	}
	if !paid.Equal(res.Cash[record.Currency]) {
		return fmt.Errorf("execution: dividend %q attribution (%s) differs from the paid amount (%s)", ev.Ref, paid, res.Cash[record.Currency])
	}
	record.Paid = true
	return k.write(receivablePrefix+ev.Ref, record)
}

// ---- split and rights ----

// restateSplit restates every lot of a split instrument.
//
// Quantity: a lot holds floor(quantity × ratio) steps; the whole steps the account holds beyond the sum of
// those floors go one each to the lots with the largest fractional entitlement (earlier (strategy, lot) on a
// tie), so the lots add up to the account's position again. Cost basis: a lot keeps its basis, so its cost
// per unit divides by the ratio. Cash in lieu: a lot whose entitlement exceeds what it holds is paid the
// difference at the event price and gives up that share of its basis (realising the difference); a lot that
// received a rounding step pays for the part beyond its entitlement at the same price, which is added to its
// basis. These payments sum to the account's cash in lieu; rounding dust goes to the largest recipient.
func (s *Store) restateSplit(tx *StoreTxn, ev ledger.BookEvent, inst ledger.Instrument, holders []holder, before ledger.Position, res ledger.EventResult) error {
	b := s.txBook(tx)
	after, err := b.PeekPosition(inst.ID)
	if err != nil {
		return err
	}
	currency := inst.SettlementCurrency
	exact := make([]dnum.Dec, len(holders))
	held := make([]int64, len(holders))
	var longOld, shortOld, longNew, shortNew int64
	for n := range holders {
		exact[n] = dnum.NewFromInt(ledger.AbsSteps(holders[n].old)).Mul(ev.Ratio)
		held[n] = exact[n].Floor().IntPart()
		if holders[n].long() {
			longOld, longNew = longOld+holders[n].old, longNew+held[n]
		} else {
			shortOld, shortNew = shortOld-holders[n].old, shortNew+held[n]
		}
	}
	// whole steps to hand out per side
	var extraLong, extraShort int64
	if longOld == before.Long.Total() && shortOld == before.Short.Total() {
		extraLong, extraShort = after.Long.Total()-longNew, after.Short.Total()-shortNew
	} else if d := after.Net() - (longNew - shortNew); d > 0 {
		extraLong = d // lots crossed inside the account: only the net is held at the venue
	} else {
		extraShort = -d
	}
	for _, long := range [2]bool{true, false} {
		extra := extraShort
		if long {
			extra = extraLong
		}
		if extra < 0 {
			return fmt.Errorf("execution: split of %s leaves the lots above the account position", inst.ID)
		}
		var order []int
		for n := range holders {
			if holders[n].long() == long && exact[n].GreaterThan(dnum.NewFromInt(held[n])) {
				order = append(order, n)
			}
		}
		sort.SliceStable(order, func(i, j int) bool {
			fi, fj := exact[order[i]].Sub(dnum.NewFromInt(held[order[i]])), exact[order[j]].Sub(dnum.NewFromInt(held[order[j]]))
			return fi.GreaterThan(fj)
		})
		if int64(len(order)) < extra {
			return fmt.Errorf("execution: split of %s cannot be attributed to its lots", inst.ID)
		}
		for _, n := range order[:extra] {
			held[n]++
		}
	}
	unitValue := inst.QuantityStep.Mul(inst.ContractSize).Mul(ev.Price)
	paid := make([]dnum.Dec, len(holders))
	realized := make([]dnum.Dec, len(holders))
	total, largest := dnum.Zero, -1
	for n := range holders {
		h := &holders[n]
		fraction := exact[n].Sub(dnum.NewFromInt(held[n]))
		value := fraction.Abs().Mul(unitValue).Round(inst.MoneyScale)
		switch {
		case fraction.IsPositive():
			basis := h.lot.CostBasis.Mul(fraction).DivRound(exact[n], inst.MoneyScale)
			realized[n] = inst.Pnl(h.long(), basis, value)
			h.lot.CostBasis = h.lot.CostBasis.Sub(basis)
			paid[n] = realized[n]
			if inst.IsCashSettled() {
				paid[n] = ledger.Signed(h.long(), value)
			}
			if largest < 0 || value.GreaterThan(paid[largest].Abs()) {
				largest = n
			}
		case fraction.IsNegative():
			h.lot.CostBasis = h.lot.CostBasis.Add(value)
			if inst.IsCashSettled() {
				paid[n] = ledger.Signed(h.long(), value).Neg()
			}
		}
		total = total.Add(paid[n])
	}
	account := res.Cash[currency]
	if inst.IsCashSettled() && largest >= 0 {
		// per-lot rounding only: at most half a money unit per lot
		dust := account.Sub(total)
		if !dust.IsZero() && dust.Abs().LessThanOrEqual(dnum.New(int64(len(holders)), -inst.MoneyScale)) {
			paid[largest], realized[largest] = paid[largest].Add(dust), realized[largest].Add(ledger.Signed(holders[largest].long(), dust))
			total = account
		}
	}
	for n := range holders {
		h := &holders[n]
		steps := held[n]
		if !h.long() {
			steps = -steps
		}
		h.lot.SignedSteps = steps
		h.lot.RealizedPnL = h.lot.RealizedPnL.Add(realized[n])
		if steps == 0 {
			h.lot.CostBasis = dnum.Zero
		}
		if err := s.writeHolder(tx, h); err != nil {
			return err
		}
		if err := s.addCashIn(tx, currency, h.lot.Strategy, paid[n]); err != nil {
			return err
		}
		if err := s.Ledger(tx, ledger.LedgerEntry{EventID: ev.ID, Kind: "BookSplit", Strategy: h.lot.Strategy, Lot: h.lot.ID, QuantityDelta: steps - h.old, CashDelta: paid[n], RealizedPnL: realized[n], AtMS: ev.AtMS}); err != nil {
			return err
		}
	}
	if inst.IsCashSettled() {
		if residual := account.Sub(total); !residual.IsZero() {
			if err := s.addCashIn(tx, currency, "", residual); err != nil {
				return err
			}
			if err := s.Ledger(tx, ledger.LedgerEntry{EventID: ev.ID, Kind: "BookSplitResidual", CashDelta: residual, AtMS: ev.AtMS}); err != nil {
				return err
			}
		}
	} else if err := s.reclassifyIn(tx, currency, ev.ID, total.Sub(account), ev.AtMS); err != nil {
		return err
	}
	if err := s.restateActual(tx, ev, inst, after, res, "RealAccountSplit"); err != nil {
		return err
	}
	return s.restateWorking(tx, inst, holders, ev.Ratio, true)
}

// restateRights books a subscribed rights issue on the lots: the subscribed steps go to the long lots pro
// rata by held quantity (allocate), each paying its steps at the subscription price into its basis.
func (s *Store) restateRights(tx *StoreTxn, ev ledger.BookEvent, inst ledger.Instrument, holders []holder, res ledger.EventResult) error {
	b := s.txBook(tx)
	after, err := b.PeekPosition(inst.ID)
	if err != nil {
		return err
	}
	if ev.Steps > 0 {
		var index []int
		var weights []int64
		for n := range holders {
			if holders[n].long() {
				index, weights = append(index, n), append(weights, holders[n].old)
			}
		}
		if len(index) == 0 {
			return fmt.Errorf("execution: rights of %s have no long lot to be subscribed for", inst.ID)
		}
		currency := inst.SettlementCurrency
		for k, share := range allocate(dnum.NewFromInt(ev.Steps), weights, 0) {
			steps := share.IntPart()
			if steps == 0 {
				continue
			}
			h := &holders[index[k]]
			cost := inst.Notional(steps, ev.Price)
			h.lot.SignedSteps += steps
			h.lot.CostBasis = h.lot.CostBasis.Add(cost)
			if err := s.writeHolder(tx, h); err != nil {
				return err
			}
			if err := s.addCashIn(tx, currency, h.lot.Strategy, cost.Neg()); err != nil {
				return err
			}
			if err := s.Ledger(tx, ledger.LedgerEntry{EventID: ev.ID, Kind: "BookRights", Strategy: h.lot.Strategy, Lot: h.lot.ID, QuantityDelta: steps, CashDelta: cost.Neg(), AtMS: ev.AtMS}); err != nil {
				return err
			}
		}
	}
	if err := s.restateActual(tx, ev, inst, after, res, "RealAccountRights"); err != nil {
		return err
	}
	return s.restateWorking(tx, inst, holders, dnum.NewFromInt(1), false)
}

// restateActual moves the account's actual position to what the Book holds after a corporate action.
func (s *Store) restateActual(tx *StoreTxn, ev ledger.BookEvent, inst ledger.Instrument, after ledger.Position, res ledger.EventResult, kind string) error {
	actual, err := s.ActualPosition(tx, StripRules(inst))
	if err != nil {
		return err
	}
	old := actual.SignedSteps
	actual.SignedSteps = after.Net()
	switch {
	case after.Long.Total() > 0 && after.Short.Total() == 0:
		actual.CostBasis = after.Long.Cost
	case after.Short.Total() > 0 && after.Long.Total() == 0:
		actual.CostBasis = after.Short.Cost
	default:
		actual.CostBasis = after.Long.Cost.Add(after.Short.Cost)
	}
	actual.RealizedPnL = actual.RealizedPnL.Add(res.Realized)
	if err := s.writeRestatedActual(tx, actual); err != nil {
		return err
	}
	return s.Ledger(tx, ledger.LedgerEntry{EventID: ev.ID, Kind: kind, QuantityDelta: actual.SignedSteps - old, CashDelta: res.Cash[inst.SettlementCurrency], RealizedPnL: res.Realized, AtMS: ev.AtMS})
}

// ---- working state around a corporate action ----

// clearWorkingOrders retires the instrument's orders that never reached the venue and refuses the event
// while anything else is working: a sent order that is not final, or a pending-book lot with a live entry,
// exit or native protection. A split or rights issue restates the pending book, so its live lots block it
// (restated); a closing event (redemption, expiry close, exercise) ends the instrument's life and only waits
// for sent orders: a pending-book entry that is not final yet has nothing left to trade, the settled instrument
// refuses it (rejectBookClosed).
func (s *Store) clearWorkingOrders(ctx context.Context, tx *StoreTxn, inst ledger.Instrument, restated bool) error {
	ids, err := tx.Repo.ActiveOrderIDs()
	if err != nil {
		return err
	}
	blocked := &WorkingStateError{Instrument: inst.ID}
	for _, id := range ids {
		order, err := s.ReadOrder(ctx, tx, id)
		if err != nil {
			return err
		}
		if order.Intent.Instrument.ID != inst.ID {
			continue
		}
		if order.State != ledger.OrderPrepared {
			blocked.Orders = append(blocked.Orders, id)
			continue
		}
		if _, err := s.MoveOrder(tx, id, order.State, ledger.EventCancelLocal, ledger.OrderFacts{}); err != nil {
			return err
		}
	}
	definitions, err := s.pendingBook(tx)
	if err != nil {
		return err
	}
	for _, d := range definitions {
		if restated && d.Instrument.ID == inst.ID && pendingWorking(d.Order) {
			blocked.Pending = append(blocked.Pending, string(d.Order.Strategy)+"/"+string(d.Order.Lot))
		}
	}
	if len(blocked.Orders) > 0 || len(blocked.Pending) > 0 {
		return blocked
	}
	return nil
}

func intentLive(i *ledger.EligibleIntent) bool {
	return i != nil && i.State != ledger.Filled && i.State != ledger.Canceled && i.State != ledger.Expired
}

func pendingWorking(o ledger.PendingOrder) bool {
	return !o.Canceled && intentLive(&o.Entry) || intentLive(o.Exit) || o.ResumeEntrySteps > 0 || o.NativeProtectionID != ""
}

func (s *Store) pendingBook(tx *StoreTxn) ([]ledger.PendingDefinition, error) {
	body, err := tx.Repo.StrategyCheckpoint(PendingBookStrategy, PendingBookName)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var definitions []ledger.PendingDefinition
	if err := json.Unmarshal([]byte(body), &definitions); err != nil {
		return nil, fmt.Errorf("execution: decode pending book: %w", err)
	}
	return definitions, nil
}

// targetRestatement tells later plans how the targets of plans made before a corporate action translate.
type targetRestatement struct {
	Instrument string
	Sequence   int64 // the latest plan when the action was booked: plans up to it are in old units
	Ratio      dnum.Dec
	Lots       []restatedLot
}

type restatedLot struct {
	Strategy ledger.StrategyID
	Lot      ledger.VirtualLotID
	Old, New int64
}

const restatePrefix = "restate/"

// restateWorking carries what the owner keeps for the instrument across the action:
//
//   - Targets of earlier plans (carried into the next combined plan for strategies that do not rebalance):
//     a target equal to the lot's old quantity becomes its new quantity, any other is scaled by the ratio
//     and floored.
//   - Pending-book lots at rest (entry finished, no exit working): Desired follows the lot. On a split the
//     protection specifications' prices (level, distance, limit, activation) are divided by the ratio and
//     rounded to the tick, and prepared protection triggers are dropped so that the next tick prepares them
//     again from the restated lot; a trailing anchor and a latched take-profit start over.
//
// Entry intents of those lots are history and stay in the units they were filled in. Strategy layers
// re-issue their own targets and price levels in the new units.
func (s *Store) restateWorking(tx *StoreTxn, inst ledger.Instrument, holders []holder, ratio dnum.Dec, prices bool) error {
	k := &storeBookBackend{s: s, tx: tx}
	sequence, err := tx.Repo.PlanSequence()
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	record := targetRestatement{Instrument: inst.ID}
	if _, err := k.read(restatePrefix+inst.ID, &record); err != nil {
		return err
	}
	if record.Sequence != sequence || record.Ratio.IsZero() {
		record = targetRestatement{Instrument: inst.ID, Sequence: sequence, Ratio: dnum.NewFromInt(1)}
	}
	record.Ratio = record.Ratio.Mul(ratio)
	changed := make(map[string][2]int64, len(holders))
	for n := range holders {
		h := &holders[n]
		if h.external {
			continue
		}
		changed[string(h.lot.Strategy)+"\x00"+string(h.lot.ID)] = [2]int64{h.old, h.lot.SignedSteps}
		merged := false
		for m := range record.Lots {
			if l := &record.Lots[m]; l.Strategy == h.lot.Strategy && l.Lot == h.lot.ID {
				l.New, merged = h.lot.SignedSteps, true
			}
		}
		if !merged {
			record.Lots = append(record.Lots, restatedLot{Strategy: h.lot.Strategy, Lot: h.lot.ID, Old: h.old, New: h.lot.SignedSteps})
		}
	}
	if err := k.write(restatePrefix+inst.ID, record); err != nil {
		return err
	}
	definitions, err := s.pendingBook(tx)
	if err != nil {
		return err
	}
	touched := false
	scalePrice := func(p dnum.Dec) dnum.Dec {
		if !p.IsPositive() {
			return p
		}
		ticks := p.Div(ratio).Div(inst.PriceTick).Round(0)
		if !ticks.IsPositive() {
			ticks = dnum.NewFromInt(1)
		}
		return ticks.Mul(inst.PriceTick)
	}
	for n := range definitions {
		d := &definitions[n]
		if d.Instrument.ID != inst.ID {
			continue
		}
		o := &d.Order
		if lot, ok := changed[string(o.Strategy)+"\x00"+string(o.Lot)]; ok && o.Desired == lot[0] {
			o.Desired = lot[1]
		} else {
			o.Desired = scaleSteps(o.Desired, ratio)
		}
		touched = true
		if !prices {
			continue
		}
		for m := range d.Specs {
			spec := &d.Specs[m]
			spec.Level, spec.Distance, spec.Limit, spec.ActivationPrice = scalePrice(spec.Level), scalePrice(spec.Distance), scalePrice(spec.Limit), scalePrice(spec.ActivationPrice)
		}
		for key := range o.Protections {
			if !o.ProtectionDone[key] {
				delete(o.Protections, key)
				delete(o.ProtectionLevels, key)
			}
		}
	}
	if !touched {
		return nil
	}
	checkpoint, err := PendingBookCheckpoint(definitions)
	if err != nil {
		return err
	}
	err = tx.Repo.PutStrategyCheckpoint(PendingBookStrategy, PendingBookName, string(checkpoint.Payload))
	return err
}

func scaleSteps(steps int64, ratio dnum.Dec) int64 {
	scaled := dnum.NewFromInt(ledger.AbsSteps(steps)).Mul(ratio).Floor().IntPart()
	if steps < 0 {
		return -scaled
	}
	return scaled
}

// restatedTargets translates the targets of a plan made before a corporate action into current units.
func (s *Store) RestatedTargets(ctx context.Context, plan ledger.Plan) ([]ledger.ExecutableTarget, error) {
	out := plan.Targets
	err := s.Commit(ctx, func(tx *StoreTxn) error {
		k := &storeBookBackend{s: s, tx: tx}
		records := make(map[string]*targetRestatement)
		copied := false
		for n, target := range plan.Targets {
			record, seen := records[target.Instrument]
			if !seen {
				record = new(targetRestatement)
				found, err := k.read(restatePrefix+target.Instrument, record)
				if err != nil {
					return err
				}
				if !found || plan.Sequence > record.Sequence {
					record = nil
				}
				records[target.Instrument] = record
			}
			if record == nil {
				continue
			}
			steps := scaleSteps(target.SignedSteps, record.Ratio)
			for _, lot := range record.Lots {
				if lot.Strategy == target.Strategy && lot.Lot == target.Lot && lot.Old == target.SignedSteps {
					steps = lot.New
				}
			}
			if steps != target.SignedSteps {
				if !copied {
					out, copied = append([]ledger.ExecutableTarget(nil), plan.Targets...), true
				}
				out[n].SignedSteps = steps
			}
		}
		return nil
	})
	return out, err
}
