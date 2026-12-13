package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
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
func (s *Store) BindInstruments(instruments ...ledger.Instrument) error {
	for _, inst := range instruments {
		if err := inst.Validate(); err != nil {
			return err
		}
		if inst.RuleBound() && inst.Rules == nil {
			return fmt.Errorf("%w: %s", ledger.ErrRulesUnbound, inst.ID)
		}
	}
	s.boundMu.Lock()
	defer s.boundMu.Unlock()
	if s.bound == nil {
		s.bound = make(map[string]ledger.Instrument)
	}
	for _, inst := range instruments {
		s.bound[inst.ID] = inst.Clone()
	}
	return nil
}


// boundByID returns the descriptor bound under id (BindInstruments).
func (s *Store) BoundByID(id string) (ledger.Instrument, bool) {
	s.boundMu.RLock()
	defer s.boundMu.RUnlock()
	known, ok := s.bound[id]
	return known, ok
}


// boundInstrument returns the descriptor with its rule set attached.
func (s *Store) BoundInstrument(inst ledger.Instrument) (ledger.Instrument, error) {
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
		return inst, fmt.Errorf("%w: %s version %s", ledger.ErrRulesUnbound, inst.ID, inst.Version)
	}
	return inst, nil
}


func (s *Store) rememberInstrument(inst ledger.Instrument) {
	if inst.Rules == nil {
		return
	}
	s.boundMu.Lock()
	if s.bound == nil {
		s.bound = make(map[string]ledger.Instrument)
	}
	if old, ok := s.bound[inst.ID]; !ok || old.Version != inst.Version {
		s.bound[inst.ID] = inst.Clone()
	}
	s.boundMu.Unlock()
}


type storeBookBackend struct {
	s  *Store
	tx *StoreTxn
}


func (k *storeBookBackend) read(name string, into any) (bool, error) {
	body, err := k.tx.Repo.StrategyCheckpoint(bookStrategy, name)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, json.Unmarshal([]byte(body), into)
}


func (k *storeBookBackend) write(name string, value any) error {
	body, err := ledger.Payload(value)
	if err != nil {
		return err
	}
	err = k.tx.Repo.PutStrategyCheckpoint(ledger.StrategyID(bookStrategy), name, body)
	return err
}


func (k *storeBookBackend) LoadPosition(id string) (*ledger.Position, error) {
	p := new(ledger.Position)
	if ok, err := k.read("pos/"+id, p); !ok || err != nil {
		return nil, err
	}
	return p, nil
}

func (k *storeBookBackend) LoadCash(currency string) (*ledger.CashAccount, error) {
	c := new(ledger.CashAccount)
	if ok, err := k.read("cash/"+currency, c); !ok || err != nil {
		return nil, err
	}
	return c, nil
}

func (k *storeBookBackend) LoadOrder(id string) (*ledger.BookOrder, error) {
	o := new(ledger.BookOrder)
	if ok, err := k.read("ord/"+id, o); !ok || err != nil {
		return nil, err
	}
	return o, nil
}

func (k *storeBookBackend) LoadReceivable(id string) (*ledger.Receivable, error) {
	r := new(ledger.Receivable)
	if ok, err := k.read("rcv/"+id, r); !ok || err != nil {
		return nil, err
	}
	return r, nil
}

func (k *storeBookBackend) LoadDays() (map[string]int32, error) {
	days := map[string]int32{}
	_, err := k.read("days", &days)
	return days, err
}


func (k *storeBookBackend) page(prefix string, each func(body string) error) error {
	after := ""
	for {
		rows, err := k.tx.Repo.StrategyCheckpointPage(bookStrategy, prefix, after, 256)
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


func (k *storeBookBackend) LoadAll(b *ledger.Book) error {
	if err := k.page("pos/", func(body string) error {
		p := new(ledger.Position)
		if err := json.Unmarshal([]byte(body), p); err != nil {
			return err
		}
		if _, ok := b.Pos[p.Instrument]; !ok {
			b.Pos[p.Instrument] = p
		}
		return nil
	}); err != nil {
		return err
	}
	return k.page("cash/", func(body string) error {
		c := new(ledger.CashAccount)
		if err := json.Unmarshal([]byte(body), c); err != nil {
			return err
		}
		if _, ok := b.CashByCurrency[c.Currency]; !ok {
			b.CashByCurrency[c.Currency] = c
		}
		return nil
	})
}


// txBook returns the account's Book bound to the transaction. Records load on demand and are written back
// by bookFlush, so a rolled-back transaction leaves no trace.
func (s *Store) txBook(tx *StoreTxn) *ledger.Book {
	if tx.bk.book == nil {
		b, _ := ledger.NewBook(ledger.BookOptions{Base: s.Key.SettlementDomain, NoDedup: true})
		b.Backend = &storeBookBackend{s: s, tx: tx}
		tx.bk.book = b
	}
	return tx.bk.book
}


func (s *Store) txBookFor(tx *StoreTxn, inst ledger.Instrument) (*ledger.Book, *ledger.BookInst, error) {
	b := s.txBook(tx)
	if bi, ok := b.Insts[inst.ID]; ok && bi.Version == inst.Version {
		return b, bi, nil
	}
	bound, err := s.BoundInstrument(inst)
	if err != nil {
		return nil, nil, err
	}
	if err := b.Register(bound); err != nil {
		return nil, nil, err
	}
	return b, b.Insts[inst.ID], nil
}


// bookFlush writes the Book records changed since the last flush and the journal entries of the event.
func (s *Store) bookFlush(tx *StoreTxn) error {
	b := tx.bk.book
	if b == nil {
		return nil
	}
	k := b.Backend.(*storeBookBackend)
	for _, id := range ledger.SortedKeys(b.Dirty.Pos) {
		if b.Pos[id] == nil {
			continue // touched and rolled back before it existed
		}
		if err := k.write("pos/"+id, b.Pos[id]); err != nil {
			return err
		}
	}
	for _, id := range ledger.SortedKeys(b.Dirty.Cash) {
		if err := k.write("cash/"+id, b.CashByCurrency[id]); err != nil {
			return err
		}
	}
	for _, id := range ledger.SortedKeys(b.Dirty.Order) {
		if err := k.write("ord/"+id, b.Orders[id]); err != nil {
			return err
		}
	}
	for _, id := range ledger.SortedKeys(b.Dirty.Recv) {
		if err := k.write("rcv/"+id, b.Recv[id]); err != nil {
			return err
		}
	}
	if b.Dirty.Days {
		if err := k.write("days", b.Days); err != nil {
			return err
		}
	}
	b.Dirty.Pos, b.Dirty.Cash, b.Dirty.Order, b.Dirty.Recv, b.Dirty.Days = nil, nil, nil, nil, false
	for n := range b.Pending {
		e := b.Pending[n]
		e.Seq = tx.bk.seq
		tx.bk.seq++
		if err := k.write(fmt.Sprintf("jnl/%s/%04d", e.EventID, e.Seq), e); err != nil {
			return err
		}
	}
	b.Pending = b.Pending[:0]
	return nil
}


// bookSession is the Book posting state of the store event in progress: the Book bound to the transaction, the
// event scope its entries carry, and what a detailed trade already posted so that the account-cash and
// position syncs post only the remainder. The accounting rules themselves live in Book; the session only
// tracks the event boundary and never reaches the repository except through the Book's backend.
type bookSession struct {
	book      *ledger.Book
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
func (s *Store) bookFill(tx *StoreTxn, order ledger.StoredOrder, report ledger.FillReport, steps int64, cost, accrued, fee dnum.Dec) (ledger.TradeResult, error) {
	var res ledger.TradeResult
	b, bi, err := s.txBookFor(tx, order.Intent.Instrument)
	if err != nil {
		return res, err
	}
	fees := ledger.FeeBreakdown{Currency: bi.SettlementCurrency, Total: fee, Commission: fee}
	if report.Fees != nil && report.Fees.Total.Equal(fee) && (report.Fees.Currency == "" || report.Fees.Currency == bi.SettlementCurrency) {
		fees = *report.Fees
	}
	offset := order.Intent.Offset
	if report.Offset != 0 {
		offset = report.Offset
	}
	tx.bk.eventAt = report.AtMS
	b.Begin(tx.bk.event, "Trade", report.AtMS)
	trade := ledger.Trade{ID: report.EventID, Instrument: bi.ID, Side: order.Intent.Side, Offset: offset, Steps: steps, Price: report.Price,
		Cost: cost, Accrued: accrued, Fee: &fees, AtMS: report.AtMS, Venue: true}
	if order.Intent.Instrument.IsOption() {
		trade.AtMS = min(trade.AtMS, order.Intent.Instrument.Option.ExpiryMS-1) // the store already validated the time
	}
	if err := b.Trade(&trade, &res); err != nil {
		b.Rollback()
		return res, err
	}
	b.Commit()
	tx.bk.posted(s.Key.SettlementDomain, bi.SettlementCurrency, res.Cash)
	tx.bk.markSynced(bi.ID)
	return res, s.bookFlush(tx)
}


// bookSyncPosition keeps the Book's net quantity equal to the store's actual position for every path that
// did not post a detailed trade (external positions, terminal settlement, option expiry).
//
// The actual position of a two-sided (hedged) instrument is restated from the Book: both sides with their
// open notionals, the net quantity, and the gross basis.
func (s *Store) bookSyncPosition(tx *StoreTxn, position *ledger.VirtualLot) error {
	synced := tx.bk.synced[position.Instrument.ID]
	b, bi, err := s.txBookFor(tx, position.Instrument)
	if err != nil {
		return err
	}
	if !synced {
		b.Begin(tx.bk.event, tx.bk.eventKind, tx.bk.eventAt)
		if err := b.SyncNet(bi, position.SignedSteps, position.CostBasis); err != nil {
			b.Rollback()
			return err
		}
		b.Commit()
		if err := s.bookFlush(tx); err != nil {
			return err
		}
	}
	if !bi.Hedged() {
		return nil
	}
	p, err := b.PeekPosition(bi.ID)
	if err != nil {
		return err
	}
	position.Sides = &ledger.PositionSides{LongSteps: p.Long.Total(), ShortSteps: p.Short.Total(), LongBasis: p.Long.Cost, ShortBasis: p.Short.Cost}
	position.SignedSteps, position.CostBasis = p.Net(), p.Long.Cost.Add(p.Short.Cost)
	return nil
}


// bookSyncCash posts to the Book whatever part of an event's account cash change was not already posted by
// a detailed trade, so that the Book's cash in the settlement domain always equals the account cash.
func (s *Store) bookSyncCash(tx *StoreTxn, delta dnum.Dec) error {
	rest := delta.Sub(tx.bk.cash)
	tx.bk.cash, tx.bk.synced = dnum.Zero, nil
	if rest.IsZero() {
		return nil
	}
	b := s.txBook(tx)
	b.Begin(tx.bk.event, tx.bk.eventKind, tx.bk.eventAt)
	if _, _, err := b.Credit(s.Key.SettlementDomain, rest, 0, ""); err != nil {
		b.Rollback()
		return err
	}
	b.Emit(ledger.BookEntry{Currency: s.Key.SettlementDomain, Cash: rest})
	b.Commit()
	return s.bookFlush(tx)
}


// hedged reports whether the account holds both directions of the instrument at once.
func (s *Store) hedged(inst ledger.Instrument) bool {
	bound, err := s.BoundInstrument(inst)
	return err == nil && bound.Hedged()
}


// bookVenueTrade posts a trade the venue reports outside the owner's orders (manual, forced) to the Book.
func (s *Store) bookVenueTrade(tx *StoreTxn, inst ledger.Instrument, id string, side ledger.OrderSide, offset rule.Offset, steps int64, price, cost, fee dnum.Dec, atMS int64) (ledger.TradeResult, error) {
	var res ledger.TradeResult
	b, bi, err := s.txBookFor(tx, inst)
	if err != nil {
		return res, err
	}
	tx.bk.eventAt = atMS
	b.Begin(tx.bk.event, "Trade", atMS)
	trade := ledger.Trade{ID: id, Instrument: bi.ID, Side: side, Offset: offset, Steps: steps, Price: price, Cost: cost,
		Fee: &ledger.FeeBreakdown{Currency: bi.SettlementCurrency, Total: fee, Commission: fee}, AtMS: atMS, Venue: true}
	if err := b.Trade(&trade, &res); err != nil {
		b.Rollback()
		return res, err
	}
	b.Commit()
	tx.bk.posted(s.Key.SettlementDomain, bi.SettlementCurrency, res.Cash)
	tx.bk.markSynced(bi.ID)
	return res, s.bookFlush(tx)
}


// BookView runs fn on a read-only view of the account's Book with every record loaded and every held
// instrument registered: positions with buckets, the cash book, CheckOrder, Value. Changes fn makes are
// discarded; the Book changes only through the store's own events.
func (s *Store) BookView(ctx context.Context, fn func(*ledger.Book) error) error {
	return s.Commit(ctx, func(tx *StoreTxn) error {
		b, _ := ledger.NewBook(ledger.BookOptions{Base: s.Key.SettlementDomain, NoDedup: true})
		b.Backend = &storeBookBackend{s: s, tx: tx}
		if err := b.LoadAll(); err != nil {
			return err
		}
		if _, err := b.Backend.LoadDays(); err != nil {
			return err
		}
		if err := b.TouchDays(); err != nil {
			return err
		}
		s.boundMu.RLock()
		bound := make([]ledger.Instrument, 0, len(s.bound))
		for _, inst := range s.bound {
			bound = append(bound, inst)
		}
		s.boundMu.RUnlock()
		if err := b.Register(bound...); err != nil {
			return err
		}
		bodys, err := tx.Repo.ActualPositions()
		if err != nil {
			return err
		}
		var held []ledger.Instrument
		for _, body := range bodys {
			var position ledger.VirtualLot
			if err := json.Unmarshal([]byte(body), &position); err != nil {
				return err
			}
			held = append(held, position.Instrument)
		}
		for _, inst := range held {
			if _, ok := b.Insts[inst.ID]; ok {
				continue
			}
			inst, err := s.BoundInstrument(inst)
			if err != nil {
				return err
			}
			if err := b.Register(inst); err != nil {
				return err
			}
		}
		b.Backend = nil // detached: nothing fn does reaches the store
		b.ClearUndo()
		return fn(b)
	})
}


// BookJournalPage pages through the whole Book journal in event-identity order: up to limit entries after
// the cursor ("" to start), and the cursor of the next page ("" when the journal is exhausted).
func (s *Store) BookJournalPage(ctx context.Context, cursor string, limit int) ([]ledger.BookEntry, string, error) {
	if limit <= 0 || limit > 4096 {
		return nil, "", errors.New("execution: journal page limit must be within 1..4096")
	}
	var entries []ledger.BookEntry
	next := ""
	err := s.Commit(ctx, func(tx *StoreTxn) error {
		entries, next = entries[:0], ""
		rows, err := tx.Repo.StrategyCheckpointPage(bookStrategy, "jnl/", cursor, limit)
		if err != nil {
			return err
		}
		for _, row := range rows {
			var e ledger.BookEntry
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
func (s *Store) BookJournal(ctx context.Context, eventID string) ([]ledger.BookEntry, error) {
	var entries []ledger.BookEntry
	err := s.Commit(ctx, func(tx *StoreTxn) error {
		k := &storeBookBackend{s: s, tx: tx}
		return k.page("jnl/"+eventID+"/", func(body string) error {
			var e ledger.BookEntry
			if err := json.Unmarshal([]byte(body), &e); err != nil {
				return err
			}
			entries = append(entries, e)
			return nil
		})
	})
	return entries, err
}


func StripRules(inst ledger.Instrument) ledger.Instrument {
	inst.Rules = nil
	return inst
}


// offsetLegs gives every coordinated leg of an instrument whose market uses open/close flags the flag its
// venue order carries: openings are flagged open, a reduction is split by rule.SplitClose over the account's
// today / yesterday buckets (one order per flag, in the rule set's order). Instruments without flags return
// the legs unchanged and no offsets. Where the rule set does not know the bucket (CoverKnown false) the
// order carries the plain close flag and the venue decides.
func (s *Store) OffsetLegs(ctx context.Context, inst ledger.Instrument, legs []ledger.ExecutionLeg) ([]ledger.ExecutionLeg, []rule.Offset, error) {
	// the instrument of a pending definition is restored from storage without its rule set: bind it first, or an
	// exit on a two-sided market would go out without its open/close flag
	if bound, err := s.BoundInstrument(inst); err != nil {
		return nil, nil, err
	} else {
		inst = bound
	}
	if !inst.UsesOffsets() {
		return legs, nil, nil
	}
	var out []ledger.ExecutionLeg
	var offsets []rule.Offset
	err := s.Commit(ctx, func(tx *StoreTxn) error {
		out, offsets = out[:0], offsets[:0]
		b, bi, err := s.txBookFor(tx, inst)
		if err != nil {
			return err
		}
		p, err := b.PositionPtr(bi)
		if err != nil {
			return err
		}
		position := p.Clone()
		b.Rollback() // reading must leave no trace
		for _, leg := range legs {
			side := ledger.Long
			if leg.Side == ledger.Buy {
				side = ledger.Short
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
				return &ledger.OrderRejection{Instrument: bi.ID, Code: why.String(), Rule: why}
			}
			for i := 0; i < n; i++ {
				steps, ok := bi.StepsOf(parts[i].Qty)
				if !ok || steps <= 0 {
					return &ledger.OrderRejection{Instrument: bi.ID, Code: rule.BadInput.String(), Rule: rule.BadInput}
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
func (s *Store) bookVenueBuckets(tx *StoreTxn, event AccountReconciliation) error {
	for _, id := range ledger.SortedKeys(event.Buckets) {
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
		ev := ledger.BookEvent{ID: event.ID, Kind: ledger.EventVenuePosition, Instrument: id, Long: report.Long, Short: report.Short, AtMS: event.AtMS}
		var res ledger.EventResult
		b.Begin(event.ID, string(ledger.EventVenuePosition), event.AtMS)
		if err := b.ApplyInto(&ev, &res); err != nil {
			b.Rollback()
			if errors.Is(err, ledger.ErrPositionMismatch) {
				return errors.Join(ErrReconciliationPositionMismatch, err)
			}
			return err
		}
		b.Commit()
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
func (s *Store) admitByRules(ctx context.Context, tx *StoreTxn, order ledger.OrderIntent, nowMS int64) error {
	if err := s.admitShortOption(ctx, tx, order, nowMS); err != nil {
		return err
	}
	rs := order.Instrument.Rules
	if rs == nil {
		return nil
	}
	reject := func(why rule.Reason) error {
		return &ledger.OrderRejection{Instrument: order.Instrument.ID, Code: why.String(), Rule: why}
	}
	qty := order.Instrument.Quantity(order.Steps)
	if !order.ReduceOnly {
		side := rule.Buy
		if order.Side == ledger.Sell {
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
	p, err := b.PositionPtr(bi)
	if err != nil {
		return err
	}
	side := ledger.Long
	if order.Side == ledger.Buy {
		side = ledger.Short
	}
	sellable := p.Side(side).Sellable()
	if !bi.Hedged() && p.Side(side).Total() == 0 {
		// a one-way reduction the book does not hold on that side is the store's own check, not a rule's
		b.Rollback()
		return nil
	}
	b.Rollback()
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
	err := s.BookView(ctx, func(b *ledger.Book) error {
		p := b.Position(instrument)
		side := func(sp *ledger.SidePosition) SideExposure {
			return SideExposure{Total: sp.Total(), Today: sp.Today, Yesterday: sp.Yesterday, Sellable: sp.Sellable(), Frozen: sp.Frozen, Cost: sp.Cost}
		}
		out.Long, out.Short, out.BucketsAssumed = side(&p.Long), side(&p.Short), p.BucketsAssumed
		return nil
	})
	return out, err
}


// SettleState is the persisted settlement schedule of the account's Book: the last rolled trading day per
// calendar and the declared, unpaid receivables (the input of SettleHost.SetSource).
func (s *Store) SettleState(ctx context.Context) (SettleState, error) {
	state := SettleState{Days: map[string]int32{}}
	err := s.Commit(ctx, func(tx *StoreTxn) error {
		k := &storeBookBackend{s: s, tx: tx}
		days, err := k.LoadDays()
		if err != nil {
			return err
		}
		state.Days = days
		return k.page("rcv/", func(body string) error {
			var r ledger.Receivable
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
