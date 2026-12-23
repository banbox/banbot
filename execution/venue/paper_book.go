package venue

import (
	"context"
	"errors"
	"fmt"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// The simulated venue keeps rule-bound instruments as ledger positions (Position): both directions of a
// two-sided market, today / yesterday buckets, sell locks, and the fee state of each working order. Every
// change runs on a scratch Book seeded with the venue's state and is absorbed on success, so a failed fill
// or event leaves the venue untouched and the durable journal can undo and replay it like any other fact.

func (a *PaperAdapter) detailOpen(instrument string) bool {
	p, ok := a.detail[instrument]
	return ok && (p.Long.Total() != 0 || p.Short.Total() != 0)
}

// addCashLocked credits venue cash of a currency. A venue not bound to an account has one currency.
func (a *PaperAdapter) addCashLocked(currency string, amount dnum.Dec) {
	if a.currency == "" || currency == "" || currency == a.currency {
		a.cash = a.cash.Add(amount)
		return
	}
	if a.cashFx == nil {
		a.cashFx = make(map[string]dnum.Dec)
	}
	a.cashFx[currency] = a.cashFx[currency].Add(amount)
}

// Cash returns the venue's cash of a currency ("" = the account's settlement domain).
func (a *PaperAdapter) Cash(currency string) dnum.Dec {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.currency == "" || currency == "" || currency == a.currency {
		return a.cash
	}
	return a.cashFx[currency]
}

// Position returns the venue's holding of a rule-bound instrument: both sides with their buckets.
func (a *PaperAdapter) Position(instrument string) ledger.Position {
	a.mu.Lock()
	defer a.mu.Unlock()
	if p, ok := a.detail[instrument]; ok {
		return p.Clone()
	}
	return ledger.Position{Instrument: instrument}
}

// scratchLocked builds a Book holding the venue's state of the given instruments.
func (a *PaperAdapter) scratchLocked(instruments ...ledger.Instrument) (*ledger.Book, error) {
	base := a.currency
	if base == "" && len(instruments) > 0 {
		base = instruments[0].SettlementCurrency
	}
	if base == "" {
		base = "paper"
	}
	b, err := ledger.NewBook(ledger.BookOptions{Base: base, NoDedup: true})
	if err != nil {
		return nil, err
	}
	for _, inst := range instruments {
		if err := b.Register(inst); err != nil {
			return nil, err
		}
		if p, ok := a.detail[inst.ID]; ok {
			held := p.Clone()
			b.Pos[inst.ID] = &held
		}
	}
	for calendar, day := range a.days {
		b.Days[calendar] = day
	}
	for id, r := range a.recv {
		held := r
		b.Recv[id] = &held
	}
	// the venue does not gate on cash: conversions and withdrawals see what it holds
	b.CashByCurrency[base] = &ledger.CashAccount{Currency: base, Available: a.cash}
	for currency, amount := range a.cashFx {
		b.CashByCurrency[currency] = &ledger.CashAccount{Currency: currency, Available: amount}
	}
	return b, nil
}

// absorbLocked takes the scratch Book's positions, days and receivables back as the venue's state.
func (a *PaperAdapter) absorbLocked(b *ledger.Book) {
	for id, p := range b.Pos {
		if a.detail == nil {
			a.detail = make(map[string]ledger.Position)
		}
		a.detail[id] = p.Clone()
		net := a.positions[id]
		net.steps = p.Net()
		switch {
		case p.Short.Total() == 0:
			net.costBasis = p.Long.Cost
		case p.Long.Total() == 0:
			net.costBasis = p.Short.Cost
		default:
			net.costBasis = p.Long.Cost.Add(p.Short.Cost)
		}
		if inst, ok := b.Instrument(id); ok {
			net.instrument = inst
		}
		a.positions[id] = net
	}
	a.days = make(map[string]int32, len(b.Days))
	for calendar, day := range b.Days {
		a.days[calendar] = day
	}
	a.absorbReceivablesLocked(b)
}

// bookFillLocked books one fill of a rule-bound order. venue relaxes the bucket and lock checks for markets
// without open/close flags, where the account owner's admission is the gate.
func (a *PaperAdapter) bookFillLocked(order *paperOrder, event string, steps int64, price dnum.Dec, nowMS int64, maker, venue bool) (ledger.TradeResult, error) {
	o := order.intent
	b, err := a.scratchLocked(o.Instrument)
	if err != nil {
		return ledger.TradeResult{}, err
	}
	b.Orders[o.ID] = &ledger.BookOrder{ID: o.ID, Instrument: o.Instrument.ID, Side: o.Side, Filled: order.filled, FeeState: order.feeState}
	// a bond trade pays (receives) accrued interest on top of the clean cost; a venue quoting dirty prices has
	// it inside the price
	accrued, err := ledger.BondTradeAccrued(o.Instrument, &a.cals, steps, nowMS)
	if err != nil {
		return ledger.TradeResult{}, err
	}
	var cost dnum.Dec
	if accrued.IsPositive() && o.Instrument.Bond.QuoteMode == ledger.BondQuoteDirty {
		cost = o.Instrument.Notional(steps, price).Sub(accrued)
	}
	res, err := b.ApplyTrade(ledger.Trade{ID: event, OrderID: o.ID, Instrument: o.Instrument.ID, Side: o.Side, Offset: o.Offset, Steps: steps,
		Price: price, Cost: cost, Accrued: accrued, Maker: maker, AtMS: nowMS, Venue: venue})
	if err != nil {
		return res, err
	}
	if res.Fee.Currency != "" && res.Fee.Currency != o.Instrument.SettlementCurrency {
		return res, ledger.Unsupported("paper fee charged in "+res.Fee.Currency+" on an instrument settled in "+o.Instrument.SettlementCurrency, o.Instrument.ID)
	}
	res.Fee.Currency = o.Instrument.SettlementCurrency
	a.absorbLocked(b)
	order.feeState = b.Orders[o.ID].FeeState
	a.addCashLocked(o.Instrument.SettlementCurrency, res.Cash)
	return res, nil
}

// bookEventLocked applies a ledger event to the venue's own state.
func (a *PaperAdapter) bookEventLocked(ev ledger.BookEvent) (ledger.EventResult, error) {
	var instruments []ledger.Instrument
	if ev.Kind == ledger.EventRollDay {
		for _, id := range ledger.SortedKeys(a.detail) {
			instruments = append(instruments, a.positions[id].instrument)
		}
	} else if ev.Instrument != "" {
		p, held := a.positions[ev.Instrument]
		if _, detailed := a.detail[ev.Instrument]; !held || !detailed || p.instrument.Rules == nil {
			return ledger.EventResult{}, nil // the venue holds nothing of it
		}
		instruments = append(instruments, p.instrument)
	}
	b, err := a.scratchLocked(instruments...)
	if err != nil {
		return ledger.EventResult{}, err
	}
	res, err := b.Apply(ev)
	if err != nil {
		return res, err
	}
	a.absorbLocked(b)
	for _, currency := range ledger.SortedKeys(res.Cash) {
		a.addCashLocked(currency, res.Cash[currency])
	}
	return res, nil
}

// plainEventLocked applies an event to a holding the venue keeps as a net position (an instrument without a rule
// set). The event runs on a scratch Book like the account ledger's, so both move by the same amounts; only the net
// position, cash and receivables are taken back, the holding stays plain.
func (a *PaperAdapter) plainEventLocked(ev ledger.BookEvent, p paperPosition) (ledger.EventResult, error) {
	if p.steps == 0 {
		return ledger.EventResult{}, nil
	}
	b, err := a.scratchLocked(p.instrument)
	if err != nil {
		return ledger.EventResult{}, err
	}
	held := ledger.Position{Instrument: ev.Instrument}
	side := ledger.SidePosition{Yesterday: ledger.AbsSteps(p.steps), Cost: p.costBasis}
	if p.steps > 0 {
		held.Long = side
	} else {
		held.Short = side
	}
	b.Pos[ev.Instrument] = &held
	res, err := b.Apply(ev)
	if err != nil {
		return res, err
	}
	now := b.Pos[ev.Instrument]
	p.steps, p.costBasis = now.Net(), now.Long.Cost.Add(now.Short.Cost)
	a.positions[ev.Instrument] = p
	a.absorbReceivablesLocked(b)
	for _, currency := range ledger.SortedKeys(res.Cash) {
		a.addCashLocked(currency, res.Cash[currency])
	}
	return res, nil
}

func (a *PaperAdapter) absorbReceivablesLocked(b *ledger.Book) {
	a.recv = make(map[string]ledger.Receivable, len(b.Recv))
	for id, r := range b.Recv {
		a.recv[id] = *r
	}
}

// bucketsLocked reports both sides of every instrument whose market distinguishes them.
func (a *PaperAdapter) bucketsLocked() map[string]ledger.VenuePosition {
	var out map[string]ledger.VenuePosition
	for id, p := range a.detail {
		inst := a.positions[id].instrument
		if !inst.Hedged() && !inst.UsesOffsets() {
			continue
		}
		var report ledger.VenuePosition
		if total := p.Long.Total(); total != 0 {
			report.Long = &ledger.VenueSide{Total: total, Today: p.Long.Today, TodayKnown: true}
		}
		if total := p.Short.Total(); total != 0 {
			report.Short = &ledger.VenueSide{Total: total, Today: p.Short.Today, TodayKnown: true}
		}
		if out == nil {
			out = make(map[string]ledger.VenuePosition)
		}
		out[id] = report
	}
	return out
}

type paperLiquidityOperation struct {
	Instrument string
	Steps      int64
}

// SetLiquidity caps the quantity one fill of the instrument can take (0 removes the cap). An order larger
// than the cap fills in parts: the first at submission, the rest one per later quote that reaches it (a
// market order at the touch). Its fee state spans all parts, so a per-order minimum is charged once.
func (a *PaperAdapter) SetLiquidity(ctx context.Context, instrument string, steps int64) error {
	if !ledger.CanonicalID(instrument) || steps < 0 {
		return errors.New("execution: invalid paper liquidity")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.mutatePaperLocked(ctx, paperOperation{Kind: "liquidity", Liquidity: &paperLiquidityOperation{instrument, steps}}, func(context.Context) error {
		a.setLiquidityLocked(instrument, steps)
		return nil
	})
}

func (a *PaperAdapter) setLiquidityLocked(instrument string, steps int64) {
	// copy on write: the journal's undo keeps the previous map
	next := make(map[string]int64, len(a.liquidity)+1)
	for id, cap := range a.liquidity {
		next[id] = cap
	}
	if steps == 0 {
		delete(next, instrument)
	} else {
		next[instrument] = steps
	}
	a.liquidity = next
}

// RollDay begins a trading day of a calendar at the venue: today's quantities become yesterday's and sell
// locks age. The account ledger books the same day with Store.ApplyBookEvent.
func (a *PaperAdapter) RollDay(ctx context.Context, calendar string, tradingDay int32) error {
	_, err := a.ApplyBookEvent(ctx, ledger.BookEvent{ID: fmt.Sprintf("paper-roll:%s:%d", calendar, tradingDay), Kind: ledger.EventRollDay, Calendar: calendar, TradingDay: tradingDay})
	return err
}

// ApplyBookEvent applies a ledger event to the simulated venue: day roll, daily mark, swap, dividend
// declaration and payment, split, rights, coupon, funding and currency conversion. It is idempotent by
// ev.ID and journaled by a durable venue. Expiry and delisting go through ApplyTerminalSettlement /
// ApplyOptionExpiry. SharedAccountBorrow.ApplyBookEvent applies an event to the venue and the account
// ledger together.
func (a *PaperAdapter) ApplyBookEvent(ctx context.Context, ev ledger.BookEvent) (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.checkBookEventLocked(ev); err != nil {
		return false, err
	}
	if _, done := a.events[ev.ID]; done {
		return false, nil
	}
	err := a.mutatePaperLocked(ctx, paperOperation{Kind: "event", Event: &ev, BooksPlain: true}, func(context.Context) error {
		return a.applyBookEventLocked(ev, true)
	})
	return err == nil, err
}

func (a *PaperAdapter) checkBookEventLocked(ev ledger.BookEvent) error {
	if !ledger.CanonicalID(ev.ID) {
		return errors.New("execution: ledger event needs an identity")
	}
	switch ev.Kind {
	case ledger.EventRollDay, ledger.EventMarkToMarket, ledger.EventSwap, ledger.EventDividend, ledger.EventDividendPay, ledger.EventSplit, ledger.EventRights, ledger.EventCoupon, ledger.EventFunding, ledger.EventConvert, ledger.EventDeposit, ledger.EventWithdraw:
	default:
		return ledger.Unsupported(string(ev.Kind)+" as a book event on the paper venue", ev.Instrument)
	}
	body, err := ledger.Payload(ev)
	if err != nil {
		return err
	}
	if old, done := a.events[ev.ID]; done && old != body {
		return fmt.Errorf("%w: %s", ledger.ErrEventReused, ev.ID)
	}
	if ev.Kind == ledger.EventSplit || ev.Kind == ledger.EventRights {
		for _, order := range a.pending {
			if order.intent.Instrument.ID == ev.Instrument && order.Open() {
				return &store.WorkingStateError{Instrument: ev.Instrument, Orders: []string{order.intent.ID}}
			}
		}
	}
	return nil
}

// applyBookEventLocked applies ev once; booksPlain also books it on holdings without a rule set (journal
// operations written before the venue did so replay without it, to match their committed proof).
func (a *PaperAdapter) applyBookEventLocked(ev ledger.BookEvent, booksPlain bool) error {
	if _, done := a.events[ev.ID]; done {
		return nil
	}
	body, err := ledger.Payload(ev)
	if err != nil {
		return err
	}
	apply := a.bookEventLocked
	if p, held := a.positions[ev.Instrument]; booksPlain && held && p.instrument.Rules == nil {
		apply = func(ev ledger.BookEvent) (ledger.EventResult, error) { return a.plainEventLocked(ev, p) }
	}
	if _, err := apply(ev); err != nil {
		return err
	}
	// copy on write: the journal's undo keeps the previous map
	next := make(map[string]string, len(a.events))
	for id, old := range a.events {
		next[id] = old
	}
	next[ev.ID] = body
	a.events = next
	return nil
}

// ApplyBookEventWith applies a ledger event to the venue under its lock, with commit posting the ledger side
// inside the venue's mutation boundary: both change or neither does.
func (a *PaperAdapter) ApplyBookEventWith(ctx context.Context, ev ledger.BookEvent, commit func(context.Context) (bool, error)) (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	venue := ev
	if ev.Kind == ledger.EventVenuePosition {
		// the venue's own report: nothing changes there
		return commit(ctx)
	}
	if err := a.checkBookEventLocked(venue); err != nil {
		return false, err
	}
	operation := paperOperation{Kind: "event", Event: &venue, BooksPlain: true}
	undo := a.paperUndoLocked(operation)
	var applied bool
	err := a.mutatePaperLocked(ctx, operation, func(ctx context.Context) error {
		var err error
		if applied, err = commit(ctx); err != nil || !applied {
			return err
		}
		return a.applyBookEventLocked(venue, true)
	})
	if err != nil && a.journal == nil {
		undo.restore(a)
	}
	return applied, err
}

// SettleState is the venue's persisted settlement schedule: the last rolled trading day per calendar and the
// declared, unpaid receivables (the input of SettleHost.SetSource).
func (a *PaperAdapter) SettleState() store.SettleState {
	a.mu.Lock()
	defer a.mu.Unlock()
	state := store.SettleState{Days: make(map[string]int32, len(a.days))}
	for calendar, day := range a.days {
		state.Days[calendar] = day
	}
	for _, id := range ledger.SortedKeys(a.recv) {
		if r := a.recv[id]; !r.Amount.IsZero() {
			state.Receivables = append(state.Receivables, r)
		}
	}
	return state
}
