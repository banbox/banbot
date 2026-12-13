package execution

import (
	"context"
	"errors"
	"fmt"

	"github.com/banbox/banbot/execution/dnum"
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
func (a *PaperAdapter) Position(instrument string) Position {
	a.mu.Lock()
	defer a.mu.Unlock()
	if p, ok := a.detail[instrument]; ok {
		return p.clone()
	}
	return Position{Instrument: instrument}
}

// scratchLocked builds a Book holding the venue's state of the given instruments.
func (a *PaperAdapter) scratchLocked(instruments ...Instrument) (*Book, error) {
	base := a.currency
	if base == "" && len(instruments) > 0 {
		base = instruments[0].SettlementCurrency
	}
	if base == "" {
		base = "paper"
	}
	b, err := NewBook(BookOptions{Base: base, NoDedup: true})
	if err != nil {
		return nil, err
	}
	for _, inst := range instruments {
		if err := b.Register(inst); err != nil {
			return nil, err
		}
		if p, ok := a.detail[inst.ID]; ok {
			held := p.clone()
			b.pos[inst.ID] = &held
		}
	}
	for calendar, day := range a.days {
		b.days[calendar] = day
	}
	for id, r := range a.recv {
		held := r
		b.recv[id] = &held
	}
	// the venue does not gate on cash: conversions and withdrawals see what it holds
	b.cash[base] = &CashAccount{Currency: base, Available: a.cash}
	for currency, amount := range a.cashFx {
		b.cash[currency] = &CashAccount{Currency: currency, Available: amount}
	}
	return b, nil
}

// absorbLocked takes the scratch Book's positions, days and receivables back as the venue's state.
func (a *PaperAdapter) absorbLocked(b *Book) {
	for id, p := range b.pos {
		if a.detail == nil {
			a.detail = make(map[string]Position)
		}
		a.detail[id] = p.clone()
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
	a.days = make(map[string]int32, len(b.days))
	for calendar, day := range b.days {
		a.days[calendar] = day
	}
	a.recv = make(map[string]Receivable, len(b.recv))
	for id, r := range b.recv {
		a.recv[id] = *r
	}
}

// bookFillLocked books one fill of a rule-bound order. venue relaxes the bucket and lock checks for markets
// without open/close flags, where the account owner's admission is the gate.
func (a *PaperAdapter) bookFillLocked(order *paperOrder, event string, steps int64, price dnum.Dec, nowMS int64, maker, venue bool) (TradeResult, error) {
	o := order.intent
	b, err := a.scratchLocked(o.Instrument)
	if err != nil {
		return TradeResult{}, err
	}
	b.orders[o.ID] = &BookOrder{ID: o.ID, Instrument: o.Instrument.ID, Side: o.Side, Filled: order.filled, FeeState: order.feeState}
	// a bond trade pays (receives) accrued interest on top of the clean cost; a venue quoting dirty prices has
	// it inside the price
	accrued, err := bondTradeAccrued(o.Instrument, &a.cals, steps, nowMS)
	if err != nil {
		return TradeResult{}, err
	}
	var cost dnum.Dec
	if accrued.IsPositive() && o.Instrument.Bond.QuoteMode == BondQuoteDirty {
		cost = o.Instrument.Notional(steps, price).Sub(accrued)
	}
	res, err := b.ApplyTrade(Trade{ID: event, OrderID: o.ID, Instrument: o.Instrument.ID, Side: o.Side, Offset: o.Offset, Steps: steps,
		Price: price, Cost: cost, Accrued: accrued, Maker: maker, AtMS: nowMS, Venue: venue})
	if err != nil {
		return res, err
	}
	if res.Fee.Currency != "" && res.Fee.Currency != o.Instrument.SettlementCurrency {
		return res, unsupported("paper fee charged in "+res.Fee.Currency+" on an instrument settled in "+o.Instrument.SettlementCurrency, o.Instrument.ID)
	}
	res.Fee.Currency = o.Instrument.SettlementCurrency
	a.absorbLocked(b)
	order.feeState = b.orders[o.ID].FeeState
	a.addCashLocked(o.Instrument.SettlementCurrency, res.Cash)
	return res, nil
}

// bookEventLocked applies a ledger event to the venue's own state.
func (a *PaperAdapter) bookEventLocked(ev BookEvent) (EventResult, error) {
	var instruments []Instrument
	if ev.Kind == EventRollDay {
		for _, id := range sortedKeys(a.detail) {
			instruments = append(instruments, a.positions[id].instrument)
		}
	} else if ev.Instrument != "" {
		p, held := a.positions[ev.Instrument]
		if _, detailed := a.detail[ev.Instrument]; !held || !detailed || p.instrument.Rules == nil {
			return EventResult{}, nil // the venue holds nothing of it
		}
		instruments = append(instruments, p.instrument)
	}
	b, err := a.scratchLocked(instruments...)
	if err != nil {
		return EventResult{}, err
	}
	res, err := b.Apply(ev)
	if err != nil {
		return res, err
	}
	a.absorbLocked(b)
	for _, currency := range sortedKeys(res.Cash) {
		a.addCashLocked(currency, res.Cash[currency])
	}
	return res, nil
}

// bucketsLocked reports both sides of every instrument whose market distinguishes them.
func (a *PaperAdapter) bucketsLocked() map[string]VenuePosition {
	var out map[string]VenuePosition
	for id, p := range a.detail {
		inst := a.positions[id].instrument
		if !inst.Hedged() && !inst.UsesOffsets() {
			continue
		}
		var report VenuePosition
		if total := p.Long.Total(); total != 0 {
			report.Long = &VenueSide{Total: total, Today: p.Long.Today, TodayKnown: true}
		}
		if total := p.Short.Total(); total != 0 {
			report.Short = &VenueSide{Total: total, Today: p.Short.Today, TodayKnown: true}
		}
		if out == nil {
			out = make(map[string]VenuePosition)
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
func (a *PaperAdapter) SetLiquidity(instrument string, steps int64) error {
	if !canonicalID(instrument) || steps < 0 {
		return errors.New("execution: invalid paper liquidity")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.mutatePaperLocked(context.Background(), paperOperation{Kind: "liquidity", Liquidity: &paperLiquidityOperation{instrument, steps}}, func(context.Context) error {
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
func (a *PaperAdapter) RollDay(calendar string, tradingDay int32) error {
	_, err := a.ApplyBookEvent(context.Background(), BookEvent{ID: fmt.Sprintf("paper-roll:%s:%d", calendar, tradingDay), Kind: EventRollDay, Calendar: calendar, TradingDay: tradingDay})
	return err
}

// ApplyBookEvent applies a ledger event to the simulated venue: day roll, daily mark, swap, dividend
// declaration and payment, split, rights, coupon, funding and currency conversion. It is idempotent by
// ev.ID and journaled by a durable venue. Expiry and delisting go through ApplyTerminalSettlement /
// ApplyOptionExpiry. SharedAccountBorrow.ApplyBookEvent applies an event to the venue and the account
// ledger together.
func (a *PaperAdapter) ApplyBookEvent(ctx context.Context, ev BookEvent) (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.checkBookEventLocked(ev); err != nil {
		return false, err
	}
	if _, done := a.events[ev.ID]; done {
		return false, nil
	}
	err := a.mutatePaperLocked(ctx, paperOperation{Kind: "event", Event: &ev}, func(context.Context) error {
		return a.applyBookEventLocked(ev)
	})
	return err == nil, err
}

func (a *PaperAdapter) checkBookEventLocked(ev BookEvent) error {
	if !canonicalID(ev.ID) {
		return errors.New("execution: ledger event needs an identity")
	}
	switch ev.Kind {
	case EventRollDay, EventMarkToMarket, EventSwap, EventDividend, EventDividendPay, EventSplit, EventRights, EventCoupon, EventFunding, EventConvert, EventDeposit, EventWithdraw:
	default:
		return unsupported(string(ev.Kind)+" as a book event on the paper venue", ev.Instrument)
	}
	body, err := payload(ev)
	if err != nil {
		return err
	}
	if old, done := a.events[ev.ID]; done && old != body {
		return fmt.Errorf("%w: %s", ErrEventReused, ev.ID)
	}
	if ev.Kind == EventSplit || ev.Kind == EventRights {
		for _, order := range a.pending {
			if order.intent.Instrument.ID == ev.Instrument && order.open() {
				return &WorkingStateError{Instrument: ev.Instrument, Orders: []string{order.intent.ID}}
			}
		}
	}
	return nil
}

func (a *PaperAdapter) applyBookEventLocked(ev BookEvent) error {
	if _, done := a.events[ev.ID]; done {
		return nil
	}
	body, err := payload(ev)
	if err != nil {
		return err
	}
	if _, err := a.bookEventLocked(ev); err != nil {
		return err
	}
	// copy on write: the journal's undo keeps the previous map
	next := make(map[string]string, len(a.events)+1)
	for id, old := range a.events {
		next[id] = old
	}
	next[ev.ID] = body
	a.events = next
	return nil
}

// ApplyBookEvent applies a ledger event to the account and, on a simulated account, to its venue, under the
// account's serialization: both change or neither does. See Store.ApplyBookEvent for the event kinds.
// Expiry and delisting take the terminal-settlement path of the account (ApplyTerminalSettlement /
// ApplyOptionExpiry).
func (b *SharedAccountBorrow) ApplyBookEvent(ev BookEvent) (bool, error) {
	if ev.Kind == EventExpiry || ev.Kind == EventDelist {
		return b.applyTerminalBookEvent(ev)
	}
	var applied bool
	err := b.use(func(s *SharedAccount) error {
		return s.owner.DoLocal(s.owner.Token(), func(ctx context.Context) error {
			commit := func(ctx context.Context) (bool, error) { return s.store.ApplyBookEvent(ctx, ev) }
			paper, simulated := simulatedVenue(s.opts.Adapter)
			if !simulated {
				var err error
				applied, err = commit(ctx)
				return err
			}
			var err error
			applied, err = paper.ApplyBookEventWith(ctx, ev, commit)
			return err
		})
	})
	if err == nil && applied {
		b.service.notifyCommitted()
	}
	return applied && err == nil, err
}

// ApplyBookEventWith applies a ledger event to the venue under its lock, with commit posting the ledger side
// inside the venue's mutation boundary: both change or neither does.
func (a *PaperAdapter) ApplyBookEventWith(ctx context.Context, ev BookEvent, commit func(context.Context) (bool, error)) (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	venue := ev
	if ev.Kind == EventVenuePosition {
		// the venue's own report: nothing changes there
		return commit(ctx)
	}
	if err := a.checkBookEventLocked(venue); err != nil {
		return false, err
	}
	operation := paperOperation{Kind: "event", Event: &venue}
	undo := a.paperUndoLocked(operation)
	var applied bool
	err := a.mutatePaperLocked(ctx, operation, func(ctx context.Context) error {
		var err error
		if applied, err = commit(ctx); err != nil || !applied {
			return err
		}
		return a.applyBookEventLocked(venue)
	})
	if err != nil && a.journal == nil {
		undo.restore(a)
	}
	return applied, err
}

func (b *SharedAccountBorrow) applyTerminalBookEvent(ev BookEvent) (bool, error) {
	var inst Instrument
	var simulated bool
	err := b.use(func(s *SharedAccount) error {
		_, simulated = simulatedVenue(s.opts.Adapter)
		known, ok := s.store.boundByID(ev.Instrument)
		if !ok {
			return fmt.Errorf("%w: %s (BindInstruments first)", ErrUnknownInstrument, ev.Instrument)
		}
		inst = known
		return nil
	})
	if err != nil {
		return false, err
	}
	if ev.Kind == EventExpiry && inst.settlement().Delivery == "physical" {
		return false, unsupported("physical delivery at expiry", inst.ID)
	}
	if !simulated {
		var applied bool
		err := b.use(func(s *SharedAccount) error {
			return s.owner.DoLocal(s.owner.Token(), func(ctx context.Context) error {
				var err error
				applied, err = s.store.ApplyBookEvent(ctx, ev)
				return err
			})
		})
		if err == nil && applied {
			b.service.notifyCommitted()
		}
		return applied && err == nil, err
	}
	if ev.Price.IsNegative() || ev.AtMS <= 0 {
		return false, errors.New("execution: settlement needs a non-negative price and a time")
	}
	if inst.IsOption() {
		if ev.Kind != EventExpiry {
			return false, unsupported("delisting of an option (settle it with Expiry)", inst.ID)
		}
		return b.ApplyOptionExpiry(OptionExpiry{Instrument: stripRules(inst), Fixing: ev.Price, FixingAtMS: inst.Option.ExpiryMS, PublishedMS: ev.AtMS, AtMS: ev.AtMS})
	}
	if ev.Kind == EventExpiry {
		if !inst.IsDated() {
			return false, fmt.Errorf("%w: %s has no expiry", ErrNotApplicable, inst.ID)
		}
		if inst.ExpiryMS > 0 && ev.AtMS < inst.ExpiryMS {
			return false, errors.New("execution: expiry settlement before the contract's expiry")
		}
		if !ev.Price.IsPositive() {
			return false, errors.New("execution: expiry needs a final settlement price")
		}
	}
	return b.ApplyTerminalSettlement(TerminalSettlement{Source: "book-event", SourceVersion: ev.ID, Instrument: stripRules(inst),
		CashValue: ev.Price, EventMS: ev.AtMS, PublishedMS: ev.AtMS, ReceivedMS: ev.AtMS, AtMS: ev.AtMS})
}

// SettleState is the venue's persisted settlement schedule: the last rolled trading day per calendar and the
// declared, unpaid receivables (the input of SettleHost.SetSource).
func (a *PaperAdapter) SettleState() SettleState {
	a.mu.Lock()
	defer a.mu.Unlock()
	state := SettleState{Days: make(map[string]int32, len(a.days))}
	for calendar, day := range a.days {
		state.Days[calendar] = day
	}
	for _, id := range sortedKeys(a.recv) {
		if r := a.recv[id]; !r.Amount.IsZero() {
			state.Receivables = append(state.Receivables, r)
		}
	}
	return state
}
