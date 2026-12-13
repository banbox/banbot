package execution

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/rule"
)

// bookStrategy is the reserved checkpoint namespace of the account's Book inside the store: cash/<currency>,
// pos/<instrument>, ord/<order>, rcv/<event>, days, and the journal jnl/<event>/<seq>. The records share the
// store's commit boundary on both backends (SQLite exec_checkpoint, memory records and cold history).
const bookStrategy = "account-book"

// BindInstruments tells the store which rule-derived descriptors its account trades. Lots, orders and plans
// persist an instrument without its rule set; the store re-binds them here by identity and version. A
// rule-derived descriptor that is not bound is refused (ErrRulesUnbound), never treated as a plain one.
// Hosts call it after opening a store and whenever an instrument version changes; descriptors passing
// through PrepareOrder with their rules attached are remembered as well.
func (s *Store) BindInstruments(instruments ...Instrument) error {
	for _, inst := range instruments {
		if err := inst.Validate(); err != nil {
			return err
		}
		if inst.RuleBound() && inst.Rules == nil {
			return fmt.Errorf("%w: %s", ErrRulesUnbound, inst.ID)
		}
	}
	s.boundMu.Lock()
	defer s.boundMu.Unlock()
	if s.bound == nil {
		s.bound = make(map[string]Instrument)
	}
	for _, inst := range instruments {
		s.bound[inst.ID] = inst.Clone()
	}
	return nil
}

// boundByID returns the descriptor bound under id (BindInstruments).
func (s *Store) boundByID(id string) (Instrument, bool) {
	s.boundMu.RLock()
	defer s.boundMu.RUnlock()
	known, ok := s.bound[id]
	return known, ok
}

// boundInstrument returns the descriptor with its rule set attached.
func (s *Store) boundInstrument(inst Instrument) (Instrument, error) {
	if inst.Rules != nil {
		return inst, nil
	}
	s.boundMu.RLock()
	known, ok := s.bound[inst.ID]
	s.boundMu.RUnlock()
	if ok && known.Version == inst.Version {
		return known, nil
	}
	if inst.RuleBound() {
		return inst, fmt.Errorf("%w: %s version %s", ErrRulesUnbound, inst.ID, inst.Version)
	}
	return inst, nil
}

func (s *Store) rememberInstrument(inst Instrument) {
	if inst.Rules == nil {
		return
	}
	s.boundMu.Lock()
	if s.bound == nil {
		s.bound = make(map[string]Instrument)
	}
	if old, ok := s.bound[inst.ID]; !ok || old.Version != inst.Version {
		s.bound[inst.ID] = inst.Clone()
	}
	s.boundMu.Unlock()
}

type storeBookBackend struct {
	s  *Store
	tx *storeTxn
}

func (k *storeBookBackend) read(name string, into any) (bool, error) {
	body, err := k.tx.repo.StrategyCheckpoint(bookStrategy, name)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, json.Unmarshal([]byte(body), into)
}

func (k *storeBookBackend) write(name string, value any) error {
	body, err := payload(value)
	if err != nil {
		return err
	}
	err = k.tx.repo.PutStrategyCheckpoint(StrategyID(bookStrategy), name, body)
	return err
}

func (k *storeBookBackend) loadPosition(id string) (*Position, error) {
	p := new(Position)
	if ok, err := k.read("pos/"+id, p); !ok || err != nil {
		return nil, err
	}
	return p, nil
}
func (k *storeBookBackend) loadCash(currency string) (*CashAccount, error) {
	c := new(CashAccount)
	if ok, err := k.read("cash/"+currency, c); !ok || err != nil {
		return nil, err
	}
	return c, nil
}
func (k *storeBookBackend) loadOrder(id string) (*BookOrder, error) {
	o := new(BookOrder)
	if ok, err := k.read("ord/"+id, o); !ok || err != nil {
		return nil, err
	}
	return o, nil
}
func (k *storeBookBackend) loadReceivable(id string) (*Receivable, error) {
	r := new(Receivable)
	if ok, err := k.read("rcv/"+id, r); !ok || err != nil {
		return nil, err
	}
	return r, nil
}
func (k *storeBookBackend) loadDays() (map[string]int32, error) {
	days := map[string]int32{}
	_, err := k.read("days", &days)
	return days, err
}

func (k *storeBookBackend) page(prefix string, each func(body string) error) error {
	after := ""
	for {
		rows, err := k.tx.repo.StrategyCheckpointPage(bookStrategy, prefix, after, 256)
		if err != nil {
			return err
		}
		n := len(rows)
		if n > 0 {
			after = rows[n-1].Name
		}
		bodies := make([]string, n)
		for i, r := range rows {
			bodies[i] = r.Payload
		}
		for _, body := range bodies {
			if err := each(body); err != nil {
				return err
			}
		}
		if n < 256 {
			return nil
		}
	}
}

func (k *storeBookBackend) loadAll(b *Book) error {
	if err := k.page("pos/", func(body string) error {
		p := new(Position)
		if err := json.Unmarshal([]byte(body), p); err != nil {
			return err
		}
		if _, ok := b.pos[p.Instrument]; !ok {
			b.pos[p.Instrument] = p
		}
		return nil
	}); err != nil {
		return err
	}
	return k.page("cash/", func(body string) error {
		c := new(CashAccount)
		if err := json.Unmarshal([]byte(body), c); err != nil {
			return err
		}
		if _, ok := b.cash[c.Currency]; !ok {
			b.cash[c.Currency] = c
		}
		return nil
	})
}

// txBook returns the account's Book bound to the transaction. Records load on demand and are written back
// by bookFlush, so a rolled-back transaction leaves no trace.
func (s *Store) txBook(tx *storeTxn) *Book {
	if tx.bk.book == nil {
		b, _ := NewBook(BookOptions{Base: s.key.SettlementDomain, NoDedup: true})
		b.backend = &storeBookBackend{s: s, tx: tx}
		tx.bk.book = b
	}
	return tx.bk.book
}

func (s *Store) txBookFor(tx *storeTxn, inst Instrument) (*Book, *bookInst, error) {
	b := s.txBook(tx)
	if bi, ok := b.insts[inst.ID]; ok && bi.Version == inst.Version {
		return b, bi, nil
	}
	bound, err := s.boundInstrument(inst)
	if err != nil {
		return nil, nil, err
	}
	if err := b.Register(bound); err != nil {
		return nil, nil, err
	}
	return b, b.insts[inst.ID], nil
}

// bookFlush writes the Book records changed since the last flush and the journal entries of the event.
func (s *Store) bookFlush(tx *storeTxn) error {
	b := tx.bk.book
	if b == nil {
		return nil
	}
	k := b.backend.(*storeBookBackend)
	for _, id := range sortedKeys(b.dirty.pos) {
		if b.pos[id] == nil {
			continue // touched and rolled back before it existed
		}
		if err := k.write("pos/"+id, b.pos[id]); err != nil {
			return err
		}
	}
	for _, id := range sortedKeys(b.dirty.cash) {
		if err := k.write("cash/"+id, b.cash[id]); err != nil {
			return err
		}
	}
	for _, id := range sortedKeys(b.dirty.order) {
		if err := k.write("ord/"+id, b.orders[id]); err != nil {
			return err
		}
	}
	for _, id := range sortedKeys(b.dirty.recv) {
		if err := k.write("rcv/"+id, b.recv[id]); err != nil {
			return err
		}
	}
	if b.dirty.days {
		if err := k.write("days", b.days); err != nil {
			return err
		}
	}
	b.dirty.pos, b.dirty.cash, b.dirty.order, b.dirty.recv, b.dirty.days = nil, nil, nil, nil, false
	for n := range b.pending {
		e := b.pending[n]
		e.Seq = tx.bk.seq
		tx.bk.seq++
		if err := k.write(fmt.Sprintf("jnl/%s/%04d", e.EventID, e.Seq), e); err != nil {
			return err
		}
	}
	b.pending = b.pending[:0]
	return nil
}

// bookSession is the Book posting state of the store event in progress: the Book bound to the transaction, the
// event scope its entries carry, and what a detailed trade already posted so that the account-cash and
// position syncs post only the remainder. The accounting rules themselves live in Book; the session only
// tracks the event boundary and never reaches the repository except through the Book's backend.
type bookSession struct {
	book      *Book
	event     string
	eventKind string
	eventAt   int64
	cash      dnum.Dec            // already posted to the Book's settlement-domain cash by a detailed trade
	synced    map[string]bool     // instruments whose Book position the event already updated
	seq       int                 // next journal sequence of the event
	cashFx    map[string]dnum.Dec // the same for currencies other than the settlement domain
}

// start scopes the Book postings of one store event.
func (k *bookSession) start(id, kind string) {
	k.event, k.eventKind, k.eventAt = id, kind, 0
	k.cash, k.synced, k.seq, k.cashFx = dnum.Zero, nil, 0, nil
}

// posted records cash a detailed Book trade already booked, so the account-cash sync skips it.
func (k *bookSession) posted(domain, currency string, amount dnum.Dec) {
	if currency == domain {
		k.cash = k.cash.Add(amount)
		return
	}
	if amount.IsZero() {
		return
	}
	if k.cashFx == nil {
		k.cashFx = make(map[string]dnum.Dec)
	}
	k.cashFx[currency] = k.cashFx[currency].Add(amount)
}

// markSynced notes that the event already restated the Book position of the instrument.
func (k *bookSession) markSynced(id string) {
	if k.synced == nil {
		k.synced = make(map[string]bool)
	}
	k.synced[id] = true
}

// bookFill posts a real-account fill to the Book: buckets, basis, itemised fee, settled / unsettled cash.
// The fill is a venue fact, so locks and bucket sizes are not enforced (Trade.Venue).
func (s *Store) bookFill(tx *storeTxn, order StoredOrder, report FillReport, steps int64, cost, accrued, fee dnum.Dec) (TradeResult, error) {
	var res TradeResult
	b, bi, err := s.txBookFor(tx, order.Intent.Instrument)
	if err != nil {
		return res, err
	}
	fees := FeeBreakdown{Currency: bi.SettlementCurrency, Total: fee, Commission: fee}
	if report.Fees != nil && report.Fees.Total.Equal(fee) && (report.Fees.Currency == "" || report.Fees.Currency == bi.SettlementCurrency) {
		fees = *report.Fees
	}
	offset := order.Intent.Offset
	if report.Offset != 0 {
		offset = report.Offset
	}
	tx.bk.eventAt = report.AtMS
	b.begin(tx.bk.event, "Trade", report.AtMS)
	trade := Trade{ID: report.EventID, Instrument: bi.ID, Side: order.Intent.Side, Offset: offset, Steps: steps, Price: report.Price,
		Cost: cost, Accrued: accrued, Fee: &fees, AtMS: report.AtMS, Venue: true}
	if order.Intent.Instrument.IsOption() {
		trade.AtMS = min(trade.AtMS, order.Intent.Instrument.Option.ExpiryMS-1) // the store already validated the time
	}
	if err := b.trade(&trade, &res); err != nil {
		b.rollback()
		return res, err
	}
	b.commit()
	tx.bk.posted(s.key.SettlementDomain, bi.SettlementCurrency, res.Cash)
	tx.bk.markSynced(bi.ID)
	return res, s.bookFlush(tx)
}

// bookSyncPosition keeps the Book's net quantity equal to the store's actual position for every path that
// did not post a detailed trade (external positions, terminal settlement, option expiry).
//
// The actual position of a two-sided (hedged) instrument is restated from the Book: both sides with their
// open notionals, the net quantity, and the gross basis.
func (s *Store) bookSyncPosition(tx *storeTxn, position *VirtualLot) error {
	synced := tx.bk.synced[position.Instrument.ID]
	b, bi, err := s.txBookFor(tx, position.Instrument)
	if err != nil {
		return err
	}
	if !synced {
		b.begin(tx.bk.event, tx.bk.eventKind, tx.bk.eventAt)
		if err := b.syncNet(bi, position.SignedSteps, position.CostBasis); err != nil {
			b.rollback()
			return err
		}
		b.commit()
		if err := s.bookFlush(tx); err != nil {
			return err
		}
	}
	if !bi.Hedged() {
		return nil
	}
	p, err := b.peekPosition(bi.ID)
	if err != nil {
		return err
	}
	position.Sides = &PositionSides{LongSteps: p.Long.Total(), ShortSteps: p.Short.Total(), LongBasis: p.Long.Cost, ShortBasis: p.Short.Cost}
	position.SignedSteps, position.CostBasis = p.Net(), p.Long.Cost.Add(p.Short.Cost)
	return nil
}

// bookSyncCash posts to the Book whatever part of an event's account cash change was not already posted by
// a detailed trade, so that the Book's cash in the settlement domain always equals the account cash.
func (s *Store) bookSyncCash(tx *storeTxn, delta dnum.Dec) error {
	rest := delta.Sub(tx.bk.cash)
	tx.bk.cash, tx.bk.synced = dnum.Zero, nil
	if rest.IsZero() {
		return nil
	}
	b := s.txBook(tx)
	b.begin(tx.bk.event, tx.bk.eventKind, tx.bk.eventAt)
	if _, _, err := b.credit(s.key.SettlementDomain, rest, 0, ""); err != nil {
		b.rollback()
		return err
	}
	b.emit(BookEntry{Currency: s.key.SettlementDomain, Cash: rest})
	b.commit()
	return s.bookFlush(tx)
}

// peekPosition reads a holding without preparing it for a change (zero value when there is none).
func (b *Book) peekPosition(id string) (Position, error) {
	p, ok := b.pos[id]
	if !ok && b.backend != nil {
		var err error
		if p, err = b.backend.loadPosition(id); err != nil {
			return Position{}, err
		}
		if p != nil {
			b.pos[id] = p
		}
	}
	if p == nil {
		return Position{Instrument: id}, nil
	}
	return p.clone(), nil
}

// hedged reports whether the account holds both directions of the instrument at once.
func (s *Store) hedged(inst Instrument) bool {
	bound, err := s.boundInstrument(inst)
	return err == nil && bound.Hedged()
}

// bookVenueTrade posts a trade the venue reports outside the owner's orders (manual, forced) to the Book.
func (s *Store) bookVenueTrade(tx *storeTxn, inst Instrument, id string, side OrderSide, offset rule.Offset, steps int64, price, cost, fee dnum.Dec, atMS int64) (TradeResult, error) {
	var res TradeResult
	b, bi, err := s.txBookFor(tx, inst)
	if err != nil {
		return res, err
	}
	tx.bk.eventAt = atMS
	b.begin(tx.bk.event, "Trade", atMS)
	trade := Trade{ID: id, Instrument: bi.ID, Side: side, Offset: offset, Steps: steps, Price: price, Cost: cost,
		Fee: &FeeBreakdown{Currency: bi.SettlementCurrency, Total: fee, Commission: fee}, AtMS: atMS, Venue: true}
	if err := b.trade(&trade, &res); err != nil {
		b.rollback()
		return res, err
	}
	b.commit()
	tx.bk.posted(s.key.SettlementDomain, bi.SettlementCurrency, res.Cash)
	tx.bk.markSynced(bi.ID)
	return res, s.bookFlush(tx)
}

// syncNet restates the net quantity without a cash effect: additions open into today's bucket, reductions
// consume the oldest quantity. With a single open side its basis follows the store's actual position.
func (b *Book) syncNet(bi *bookInst, net int64, basis dnum.Dec) error {
	p, err := b.position(bi)
	if err != nil {
		return err
	}
	delta := net - p.Net()
	if delta == 0 {
		return nil
	}
	grow, shrink := Long, Short
	if delta < 0 {
		grow, shrink, delta = Short, Long, -delta
	}
	if sp := p.Side(shrink); sp.Total() > 0 {
		cut := min(delta, sp.Total())
		fromYd := min(cut, sp.Yesterday)
		sp.Cost = sp.Cost.Sub(partOf(sp.Cost, cut, sp.Total(), bi.MoneyScale))
		sp.Yesterday -= fromYd
		sp.Today -= cut - fromYd
		if locked := sp.Locked(); locked > sp.Total() {
			trimLocks(sp, locked-sp.Total())
		}
		sp.Frozen = min(sp.Frozen, sp.Total())
		if sp.Total() == 0 {
			*sp = SidePosition{}
		}
		delta -= cut
		b.emit(BookEntry{Instrument: bi.ID, Side: shrink, Steps: -cut, Today: -(cut - fromYd), Yesterday: -fromYd, Note: "ledger sync"})
	}
	if delta > 0 {
		sp := p.Side(grow)
		sp.Today += delta
		b.emit(BookEntry{Instrument: bi.ID, Side: grow, Steps: delta, Today: delta, Note: "ledger sync"})
	}
	if long, short := p.Long.Total(), p.Short.Total(); long > 0 && short == 0 {
		p.Long.Cost = basis
	} else if short > 0 && long == 0 {
		p.Short.Cost = basis
	}
	return nil
}

// BookView runs fn on a read-only view of the account's Book with every record loaded and every held
// instrument registered: positions with buckets, the cash book, CheckOrder, Value. Changes fn makes are
// discarded; the Book changes only through the store's own events.
func (s *Store) BookView(ctx context.Context, fn func(*Book) error) error {
	return s.commit(ctx, func(tx *storeTxn) error {
		b, _ := NewBook(BookOptions{Base: s.key.SettlementDomain, NoDedup: true})
		b.backend = &storeBookBackend{s: s, tx: tx}
		if err := b.loadAll(); err != nil {
			return err
		}
		if _, err := b.backend.loadDays(); err != nil {
			return err
		}
		if err := b.touchDays(); err != nil {
			return err
		}
		s.boundMu.RLock()
		bound := make([]Instrument, 0, len(s.bound))
		for _, inst := range s.bound {
			bound = append(bound, inst)
		}
		s.boundMu.RUnlock()
		if err := b.Register(bound...); err != nil {
			return err
		}
		bodys, err := tx.repo.ActualPositions()
		if err != nil {
			return err
		}
		var held []Instrument
		for _, body := range bodys {
			var position VirtualLot
			if err := json.Unmarshal([]byte(body), &position); err != nil {
				return err
			}
			held = append(held, position.Instrument)
		}
		for _, inst := range held {
			if _, ok := b.insts[inst.ID]; ok {
				continue
			}
			inst, err := s.boundInstrument(inst)
			if err != nil {
				return err
			}
			if err := b.Register(inst); err != nil {
				return err
			}
		}
		b.backend = nil // detached: nothing fn does reaches the store
		b.clearUndo()
		return fn(b)
	})
}

// BookJournalPage pages through the whole Book journal in event-identity order: up to limit entries after
// the cursor ("" to start), and the cursor of the next page ("" when the journal is exhausted).
func (s *Store) BookJournalPage(ctx context.Context, cursor string, limit int) ([]BookEntry, string, error) {
	if limit <= 0 || limit > 4096 {
		return nil, "", errors.New("execution: journal page limit must be within 1..4096")
	}
	var entries []BookEntry
	next := ""
	err := s.commit(ctx, func(tx *storeTxn) error {
		entries, next = entries[:0], ""
		rows, err := tx.repo.StrategyCheckpointPage(bookStrategy, "jnl/", cursor, limit)
		if err != nil {
			return err
		}
		for _, row := range rows {
			var e BookEntry
			if err := json.Unmarshal([]byte(row.Payload), &e); err != nil {
				return err
			}
			entries, next = append(entries, e), row.Name
		}
		if len(entries) < limit {
			next = ""
		}
		return nil
	})
	return entries, next, err
}

// BookJournal returns the journal entries the Book wrote for one committed store event (the identity in
// the committed event log; a venue fill is committed under its normalised report identity), in order.
func (s *Store) BookJournal(ctx context.Context, eventID string) ([]BookEntry, error) {
	var entries []BookEntry
	err := s.commit(ctx, func(tx *storeTxn) error {
		k := &storeBookBackend{s: s, tx: tx}
		return k.page("jnl/"+eventID+"/", func(body string) error {
			var e BookEntry
			if err := json.Unmarshal([]byte(body), &e); err != nil {
				return err
			}
			entries = append(entries, e)
			return nil
		})
	})
	return entries, err
}

func stripRules(inst Instrument) Instrument {
	inst.Rules = nil
	return inst
}

// offsetLegs gives every coordinated leg of an instrument whose market uses open/close flags the flag its
// venue order carries: openings are flagged open, a reduction is split by rule.SplitClose over the account's
// today / yesterday buckets (one order per flag, in the rule set's order). Instruments without flags return
// the legs unchanged and no offsets. Where the rule set does not know the bucket (CoverKnown false) the
// order carries the plain close flag and the venue decides.
func (s *Store) offsetLegs(ctx context.Context, inst Instrument, legs []ExecutionLeg) ([]ExecutionLeg, []rule.Offset, error) {
	// the instrument of a pending definition is restored from storage without its rule set: bind it first, or an
	// exit on a two-sided market would go out without its open/close flag
	if bound, err := s.boundInstrument(inst); err != nil {
		return nil, nil, err
	} else {
		inst = bound
	}
	if !inst.UsesOffsets() {
		return legs, nil, nil
	}
	var out []ExecutionLeg
	var offsets []rule.Offset
	err := s.commit(ctx, func(tx *storeTxn) error {
		out, offsets = out[:0], offsets[:0]
		b, bi, err := s.txBookFor(tx, inst)
		if err != nil {
			return err
		}
		p, err := b.position(bi)
		if err != nil {
			return err
		}
		position := p.clone()
		b.rollback() // reading must leave no trace
		for _, leg := range legs {
			side := Long
			if leg.Side == Buy {
				side = Short
			}
			sp := position.Side(side)
			opening := leg
			opening.Steps = 0
			if !leg.ReduceOnly {
				// The owner nets: where the account holds the opposite direction of a two-sided instrument
				// (a manual or attributed position), an increase unwinds it before it opens. The order
				// still increases the net position, so it is not reduce-only; its flag names the bucket.
				unwind := int64(0)
				if bi.Hedged() {
					unwind = min(leg.Steps, sp.Total())
				}
				opening.Steps = leg.Steps - unwind
				if unwind == 0 {
					out, offsets = append(out, opening), append(offsets, rule.OffsetOpen)
					continue
				}
				leg.Steps = unwind
			}
			parts, n, why := bi.Rules.SplitClose(bi.Quantity(leg.Steps), bi.Quantity(sp.Today), bi.Quantity(sp.Yesterday))
			if why != rule.OK {
				return &OrderRejection{Instrument: bi.ID, Code: why.String(), Rule: why}
			}
			for i := 0; i < n; i++ {
				steps, ok := bi.StepsOf(parts[i].Qty)
				if !ok || steps <= 0 {
					return &OrderRejection{Instrument: bi.ID, Code: rule.BadInput.String(), Rule: rule.BadInput}
				}
				part := leg
				part.Steps = steps
				out, offsets = append(out, part), append(offsets, parts[i].Send)
				// later legs of the same plan see what this one consumes
				switch parts[i].Offset {
				case rule.OffsetCloseToday:
					sp.Today -= steps
				case rule.OffsetCloseYesterday:
					sp.Yesterday -= steps
				default:
					fromYd := min(steps, sp.Yesterday)
					sp.Yesterday -= fromYd
					sp.Today -= steps - fromYd
				}
			}
			if opening.Steps > 0 {
				out, offsets = append(out, opening), append(offsets, rule.OffsetOpen)
			}
		}
		return nil
	})
	return out, offsets, err
}

// bookVenueBuckets restates the Book's today / yesterday buckets from a reconciled venue report, for bound
// instruments whose market distinguishes them. A side whose total disagrees fails the reconciliation.
func (s *Store) bookVenueBuckets(tx *storeTxn, event AccountReconciliation) error {
	for _, id := range sortedKeys(event.Buckets) {
		s.boundMu.RLock()
		inst, ok := s.bound[id]
		s.boundMu.RUnlock()
		if !ok || !inst.UsesOffsets() && !inst.Hedged() {
			continue
		}
		b, _, err := s.txBookFor(tx, inst)
		if err != nil {
			return err
		}
		report := event.Buckets[id]
		ev := BookEvent{ID: event.ID, Kind: EventVenuePosition, Instrument: id, Long: report.Long, Short: report.Short, AtMS: event.AtMS}
		var res EventResult
		b.begin(event.ID, string(EventVenuePosition), event.AtMS)
		if err := b.apply(&ev, &res); err != nil {
			b.rollback()
			if errors.Is(err, ErrPositionMismatch) {
				return errors.Join(ErrReconciliationPositionMismatch, err)
			}
			return err
		}
		b.commit()
		if err := s.bookFlush(tx); err != nil {
			return err
		}
	}
	return nil
}

// admitByRules is the rule-set entry check of a real order on a rule-bound instrument, with typed
// rejections (*OrderRejection): status and short-selling permission, the lot / step grid and minimums, the
// minimum order value, and for a reduction the quantity that is sellable now (T+N lock, odd-lot rule).
// Plain instruments are not checked here. A resting conditional reduction is checked for the grid only: it
// may be placed while its quantity is still locked and is re-validated by the venue when it triggers.
func (s *Store) admitByRules(ctx context.Context, tx *storeTxn, order OrderIntent, nowMS int64) error {
	if err := s.admitShortOption(ctx, tx, order, nowMS); err != nil {
		return err
	}
	rs := order.Instrument.Rules
	if rs == nil {
		return nil
	}
	reject := func(why rule.Reason) error {
		return &OrderRejection{Instrument: order.Instrument.ID, Code: why.String(), Rule: why}
	}
	qty := order.Instrument.Quantity(order.Steps)
	if !order.ReduceOnly {
		side := rule.Buy
		if order.Side == Sell {
			side = rule.Sell
		}
		if why := rs.CanOpen(side); why != rule.OK {
			return reject(why)
		}
		rounded, why := rs.RoundQty(true, qty, 0)
		if why != rule.OK {
			return reject(why)
		}
		if steps, ok := order.Instrument.StepsOf(rounded); !ok || steps != order.Steps {
			return reject(rule.BelowLot)
		}
		if why := rs.CheckNotional(order.Observation.Price.InexactFloat64(), qty); why != rule.OK {
			return reject(why)
		}
		return nil
	}
	if order.Conditional != nil {
		return nil
	}
	b, bi, err := s.txBookFor(tx, order.Instrument)
	if err != nil {
		return err
	}
	p, err := b.position(bi)
	if err != nil {
		return err
	}
	side := Long
	if order.Side == Buy {
		side = Short
	}
	sellable := p.Side(side).Sellable()
	if !bi.Hedged() && p.Side(side).Total() == 0 {
		// a one-way reduction the book does not hold on that side is the store's own check, not a rule's
		b.rollback()
		return nil
	}
	b.rollback()
	if why := rs.CanClose(qty, bi.Quantity(sellable)); why != rule.OK {
		return reject(why)
	}
	rounded, why := rs.RoundQty(false, qty, bi.Quantity(sellable))
	if why != rule.OK {
		return reject(why)
	}
	if steps, ok := bi.StepsOf(rounded); !ok || steps != order.Steps {
		return reject(rule.BelowLot)
	}
	return nil
}

// SideExposure is one direction of an instrument in the account's ledger, in steps.
type SideExposure struct {
	Total, Today, Yesterday int64
	Sellable                int64 // not locked (T+N) and not reserved by a working order
	Frozen                  int64 // reserved by working reductions
	Cost                    dnum.Dec
}

// InstrumentExposure is the account's holding of an instrument per direction.
type InstrumentExposure struct {
	Instrument  string
	Long, Short SideExposure
	// BucketsAssumed: the today / yesterday split follows a bookkeeping assumption until the venue reports it.
	BucketsAssumed bool
}

// Net is the signed quantity.
func (e InstrumentExposure) Net() int64 { return e.Long.Total - e.Short.Total }

// Exposure reads the account's holding of an instrument per direction from its ledger: total, today /
// yesterday, sellable and frozen quantity. An instrument never held is all zeros.
func (s *Store) Exposure(ctx context.Context, instrument string) (InstrumentExposure, error) {
	out := InstrumentExposure{Instrument: instrument}
	err := s.BookView(ctx, func(b *Book) error {
		p := b.Position(instrument)
		side := func(sp *SidePosition) SideExposure {
			return SideExposure{Total: sp.Total(), Today: sp.Today, Yesterday: sp.Yesterday, Sellable: sp.Sellable(), Frozen: sp.Frozen, Cost: sp.Cost}
		}
		out.Long, out.Short, out.BucketsAssumed = side(&p.Long), side(&p.Short), p.BucketsAssumed
		return nil
	})
	return out, err
}

// Exposure reads the account's holding of an instrument per direction (Store.Exposure).
func (b *SharedAccountBorrow) Exposure(ctx context.Context, instrument string) (InstrumentExposure, error) {
	var out InstrumentExposure
	err := b.use(func(s *SharedAccount) error {
		return s.owner.DoLocal(s.owner.Token(), func(ownerCtx context.Context) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			var err error
			out, err = s.store.Exposure(ownerCtx, instrument)
			return err
		})
	})
	return out, err
}

// SettleState is the persisted settlement schedule of the account's Book: the last rolled trading day per
// calendar and the declared, unpaid receivables (the input of SettleHost.SetSource).
func (s *Store) SettleState(ctx context.Context) (SettleState, error) {
	state := SettleState{Days: map[string]int32{}}
	err := s.commit(ctx, func(tx *storeTxn) error {
		k := &storeBookBackend{s: s, tx: tx}
		days, err := k.loadDays()
		if err != nil {
			return err
		}
		state.Days = days
		return k.page("rcv/", func(body string) error {
			var r Receivable
			if err := json.Unmarshal([]byte(body), &r); err != nil {
				return err
			}
			if !r.Amount.IsZero() {
				state.Receivables = append(state.Receivables, r)
			}
			return nil
		})
	})
	return state, err
}
