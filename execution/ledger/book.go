package ledger

import (
	"errors"
	"fmt"
	"hash/fnv"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/rule"
)

// Book is the multi-asset ledger of one account: a cash book with one bucket set per currency, positions with
// today / yesterday / frozen / sellable quantities per side, the fee state of working orders, and a journal.
//
// It is a deterministic state machine. Every change is an event (a Trade or a BookEvent) with an identity;
// an event is applied completely or not at all, and applying it again changes nothing. The Book never reads
// a clock or a calendar: trading-day boundaries arrive as RollDay events issued by the caller from the
// instrument's calendar.
//
// A Book has a single writer. It is used directly by simulations (in memory, see NewBook) and through a
// Store, which loads and saves its records inside the account's commit boundary (see Store.Book).
type Book struct {
	base           string
	Insts          map[string]*BookInst    `json:"-"`
	CashByCurrency map[string]*CashAccount `json:"-"`
	Pos            map[string]*Position    `json:"-"`
	Orders         map[string]*BookOrder   `json:"-"`
	Recv           map[string]*Receivable  `json:"-"`
	Days           map[string]int32        `json:"-"`
	seen           map[string]uint64       // nil: the caller deduplicates events
	scales         map[string]int32
	vals           map[string]*positionValue // Value's per-instrument results, see positionValue
	// valuedAtMS is the time Value accrues bond interest to (SetValuationTime).
	valuedAtMS int64
	// track and agg are the incremental valuation (TrackMarks); agg is nil until the first Value builds it.
	track bool
	agg   *valAgg

	Backend bookBackend `json:"-"`
	sink    func(BookEntry)
	entries []BookEntry
	keep    bool

	// scope of the event being applied
	event   string
	kind    string
	atMS    int64
	Pending []BookEntry `json:"-"`
	undo    bookUndo
	Dirty   bookDirty `json:"-"`
}

// bookInst caches what the hot path needs of a registered instrument.
type BookInst struct {
	Instrument
	stepF      float64
	usesOffset bool
	lockDays   int
	settle     rule.Settlement
	coverKnown bool
	// accrKey and accrPer cache the accrued interest per quantity unit of a bond (see accruedValue).
	accrKey int64
	accrPer dnum.Dec
	// linear / spot fast path: the strategy choices of the trade loop, resolved once at registration
	CashSettled  bool `json:"-"`
	Spot         bool `json:"-"`
	inverse      bool
	option       bool
	dated        bool
	ShortDefault bool `json:"-"`
	lifeChecked  bool
}

func (bi *BookInst) IsCashSettled() bool { return bi.CashSettled }

func (bi *BookInst) IsSpot() bool { return bi.Spot }

func (bi *BookInst) IsInverse() bool { return bi.inverse }

func (bi *BookInst) IsOption() bool { return bi.option }

func (bi *BookInst) IsDated() bool { return bi.dated }

// pnl, ValidMark, ShortAllowed and CheckExecutionTime are the Valuation / Settlement / Lifecycle strategies
// of the instrument, specialised on the cached flags for the Book's hot loops (same results as the model).
func (bi *BookInst) Pnl(long bool, basis, value dnum.Dec) dnum.Dec {
	if long != bi.inverse {
		return value.Sub(basis)
	}
	return basis.Sub(value)
}

func (bi *BookInst) ValidMark(p dnum.Dec) bool { return p.IsPositive() || bi.option && p.IsZero() }

func (bi *BookInst) ShortAllowed() bool {
	if bi.Rules != nil {
		return bi.Rules.ShortAllowed()
	}
	return bi.ShortDefault
}

func (bi *BookInst) CheckExecutionTime(atMS int64) error {
	if !bi.lifeChecked {
		return nil
	}
	return bi.Instrument.CheckExecutionTime(atMS)
}

// BookOptions configures NewBook.
type BookOptions struct {
	// Base is the account's base currency: the currency equity and margin are reported in.
	Base string
	// MoneyScales gives the decimals of currencies that are not the settlement currency of a registered
	// instrument (fee and dividend currencies). Unlisted currencies use 8.
	MoneyScales map[string]int32
	// KeepJournal retains journal entries in memory (Journal). Journal receives each entry when the event
	// that produced it is committed.
	KeepJournal bool
	Journal     func(BookEntry)
	// NoDedup turns the in-memory event-identity check off for callers that guarantee unique events.
	NoDedup bool
}

// NewBook creates an empty in-memory ledger.
func NewBook(opt BookOptions) (*Book, error) {
	if !CanonicalID(opt.Base) {
		return nil, errors.New("execution: ledger needs a base currency")
	}
	b := &Book{base: opt.Base, Insts: map[string]*BookInst{}, CashByCurrency: map[string]*CashAccount{}, Pos: map[string]*Position{},
		Orders: map[string]*BookOrder{}, Recv: map[string]*Receivable{}, Days: map[string]int32{}, scales: map[string]int32{},
		sink: opt.Journal, keep: opt.KeepJournal}
	for c, s := range opt.MoneyScales {
		b.scales[c] = s
	}
	if !opt.NoDedup {
		b.seen = map[string]uint64{}
	}
	return b, nil
}

// Base is the account's base currency.
func (b *Book) Base() string { return b.base }

// Register binds an instrument to the ledger. Re-registering the same version is a no-op; a different
// version replaces the descriptor only while the ledger holds no position in it.
func (b *Book) Register(instruments ...Instrument) error {
	for _, inst := range instruments {
		if err := inst.validateBook(); err != nil {
			return err
		}
		if inst.RuleBound() && inst.Rules == nil {
			return fmt.Errorf("%w: %s", ErrRulesUnbound, inst.ID)
		}
		if old, ok := b.Insts[inst.ID]; ok && old.Version != inst.Version {
			if p := b.Pos[inst.ID]; p != nil && (p.Long.Total() != 0 || p.Short.Total() != 0) {
				return fmt.Errorf("execution: instrument %s changed version with an open position", inst.ID)
			}
		}
		bi := &BookInst{Instrument: inst.Clone(), stepF: inst.QuantityStep.InexactFloat64(), usesOffset: inst.UsesOffsets(),
			lockDays: inst.SellLockDays(), settle: inst.Settlement(), coverKnown: inst.Rules == nil || inst.Rules.CoverKnown(),
			CashSettled: inst.IsCashSettled(), Spot: inst.IsSpot(), inverse: inst.IsInverse(), option: inst.IsOption(), dated: inst.IsDated(),
			ShortDefault: inst.Model().Settlement.DefaultShort(), lifeChecked: inst.IsOption() || inst.Bond != nil}
		b.Insts[inst.ID] = bi
		b.touchValue(inst.ID)
		if _, ok := b.scales[inst.SettlementCurrency]; !ok {
			b.scales[inst.SettlementCurrency] = inst.MoneyScale
		}
	}
	return nil
}

// Instrument returns a registered descriptor.
func (b *Book) Instrument(id string) (Instrument, bool) {
	bi, ok := b.Insts[id]
	if !ok {
		return Instrument{}, false
	}
	return bi.Instrument, true
}

func (b *Book) inst(id string) (*BookInst, error) {
	bi, ok := b.Insts[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknownInstrument, id)
	}
	return bi, nil
}

func (b *Book) scale(currency string) int32 {
	if s, ok := b.scales[currency]; ok {
		return s
	}
	return 8
}

// ---- record access with undo and dirty tracking ----

type bookBackend interface {
	LoadPosition(id string) (*Position, error) // nil when absent
	LoadCash(currency string) (*CashAccount, error)
	LoadOrder(id string) (*BookOrder, error)
	LoadReceivable(id string) (*Receivable, error)
	LoadDays() (map[string]int32, error)
	LoadAll(b *Book) error
}

type posUndo struct {
	id  string
	had bool
	old Position
}

type cashUndo struct {
	id  string
	had bool
	old CashAccount
}

type orderUndo struct {
	id  string
	had bool
	old BookOrder
}

type recvUndo struct {
	id  string
	had bool
	old Receivable
}

type bookUndo struct {
	pos   []posUndo
	cash  []cashUndo
	order []orderUndo
	recv  []recvUndo
	days  map[string]int32
	hasDs bool
}

type bookDirty struct {
	Pos                   map[string]bool `json:"-"`
	Cash                  map[string]bool `json:"-"`
	Order                 map[string]bool `json:"-"`
	Recv                  map[string]bool `json:"-"`
	Days                  bool            `json:"-"`
	loadedDays, loadedAll bool
}

func (d *bookDirty) mark(set *map[string]bool, id string) {
	if *set == nil {
		*set = map[string]bool{}
	}
	(*set)[id] = true
}

func (b *Book) PositionPtr(bi *BookInst) (*Position, error) {
	id := bi.ID
	p, ok := b.Pos[id]
	if !ok && b.Backend != nil {
		var err error
		if p, err = b.Backend.LoadPosition(id); err != nil {
			return nil, err
		}
		if p != nil {
			b.Pos[id] = p
			ok = true
		}
	}
	for _, u := range b.undo.pos {
		if u.id == id {
			return p, nil
		}
	}
	if !ok {
		p = &Position{Instrument: id, Version: bi.Version, Calendar: bi.Calendar}
		b.Pos[id] = p
		b.undo.pos = append(b.undo.pos, posUndo{id: id})
	} else {
		b.undo.pos = append(b.undo.pos, posUndo{id: id, had: true, old: p.Clone()})
	}
	if b.Backend != nil {
		b.Dirty.mark(&b.Dirty.Pos, id)
	}
	return p, nil
}

// heldPosition prepares an existing position for a change that needs no instrument descriptor.
func (b *Book) heldPosition(id string) *Position {
	p := b.Pos[id]
	for _, u := range b.undo.pos {
		if u.id == id {
			return p
		}
	}
	b.undo.pos = append(b.undo.pos, posUndo{id: id, had: true, old: p.Clone()})
	if b.Backend != nil {
		b.Dirty.mark(&b.Dirty.Pos, id)
	}
	return p
}

func (b *Book) cashOf(currency string) (*CashAccount, error) {
	if !CanonicalID(currency) {
		return nil, errors.New("execution: cash needs a currency")
	}
	c, ok := b.CashByCurrency[currency]
	if !ok && b.Backend != nil {
		var err error
		if c, err = b.Backend.LoadCash(currency); err != nil {
			return nil, err
		}
		if c != nil {
			b.CashByCurrency[currency] = c
			ok = true
		}
	}
	for _, u := range b.undo.cash {
		if u.id == currency {
			return c, nil
		}
	}
	if !ok {
		c = &CashAccount{Currency: currency}
		b.CashByCurrency[currency] = c
		b.undo.cash = append(b.undo.cash, cashUndo{id: currency})
	} else {
		b.undo.cash = append(b.undo.cash, cashUndo{id: currency, had: true, old: c.Clone()})
	}
	if b.Backend != nil {
		b.Dirty.mark(&b.Dirty.Cash, currency)
	}
	return c, nil
}

// orderOf returns the working order, creating its state when create is set.
func (b *Book) orderOf(id string, create bool) (*BookOrder, error) {
	o, ok := b.Orders[id]
	if !ok && b.Backend != nil {
		var err error
		if o, err = b.Backend.LoadOrder(id); err != nil {
			return nil, err
		}
		if o != nil {
			b.Orders[id] = o
			ok = true
		}
	}
	if !ok && !create {
		return nil, nil
	}
	for _, u := range b.undo.order {
		if u.id == id {
			return o, nil
		}
	}
	if !ok {
		o = &BookOrder{ID: id}
		b.Orders[id] = o
		b.undo.order = append(b.undo.order, orderUndo{id: id})
	} else {
		b.undo.order = append(b.undo.order, orderUndo{id: id, had: true, old: *o})
	}
	if b.Backend != nil {
		b.Dirty.mark(&b.Dirty.Order, id)
	}
	return o, nil
}

func (b *Book) receivable(id string, create bool) (*Receivable, error) {
	r, ok := b.Recv[id]
	if !ok && b.Backend != nil {
		var err error
		if r, err = b.Backend.LoadReceivable(id); err != nil {
			return nil, err
		}
		if r != nil {
			b.Recv[id] = r
			ok = true
		}
	}
	if !ok && !create {
		return nil, nil
	}
	for _, u := range b.undo.recv {
		if u.id == id {
			return r, nil
		}
	}
	if !ok {
		r = &Receivable{ID: id}
		b.Recv[id] = r
		b.undo.recv = append(b.undo.recv, recvUndo{id: id})
	} else {
		b.undo.recv = append(b.undo.recv, recvUndo{id: id, had: true, old: *r})
	}
	if b.Backend != nil {
		b.Dirty.mark(&b.Dirty.Recv, id)
	}
	return r, nil
}

func (b *Book) TouchDays() error {
	if b.Backend != nil && !b.Dirty.loadedDays {
		days, err := b.Backend.LoadDays()
		if err != nil {
			return err
		}
		for k, v := range days {
			b.Days[k] = v
		}
		b.Dirty.loadedDays = true
	}
	if !b.undo.hasDs {
		b.undo.days = make(map[string]int32, len(b.Days))
		for k, v := range b.Days {
			b.undo.days[k] = v
		}
		b.undo.hasDs = true
	}
	b.Dirty.Days = true
	return nil
}

// loadAll makes every stored record resident (needed by events and views that span the account).
func (b *Book) LoadAll() error {
	if b.Backend == nil || b.Dirty.loadedAll {
		return nil
	}
	if err := b.Backend.LoadAll(b); err != nil {
		return err
	}
	b.Dirty.loadedAll = true
	return nil
}

func (b *Book) Begin(id, kind string, atMS int64) {
	b.event, b.kind, b.atMS = id, kind, atMS
	b.Pending = b.Pending[:0]
}

func (b *Book) Rollback() {
	for n := len(b.undo.pos) - 1; n >= 0; n-- {
		if u := &b.undo.pos[n]; u.had {
			*b.Pos[u.id] = u.old
		} else {
			delete(b.Pos, u.id)
		}
	}
	for n := len(b.undo.cash) - 1; n >= 0; n-- {
		if u := &b.undo.cash[n]; u.had {
			*b.CashByCurrency[u.id] = u.old
		} else {
			delete(b.CashByCurrency, u.id)
		}
	}
	for n := len(b.undo.order) - 1; n >= 0; n-- {
		if u := &b.undo.order[n]; u.had {
			*b.Orders[u.id] = u.old
		} else {
			delete(b.Orders, u.id)
		}
	}
	for n := len(b.undo.recv) - 1; n >= 0; n-- {
		if u := &b.undo.recv[n]; u.had {
			*b.Recv[u.id] = u.old
		} else {
			delete(b.Recv, u.id)
		}
	}
	if b.undo.hasDs {
		b.Days = b.undo.days
	}
	b.ClearUndo()
	b.Pending = b.Pending[:0]
}

func (b *Book) ClearUndo() {
	b.touchUndone()
	b.undo.pos, b.undo.cash, b.undo.order, b.undo.recv = b.undo.pos[:0], b.undo.cash[:0], b.undo.order[:0], b.undo.recv[:0]
	b.undo.days, b.undo.hasDs = nil, false
}

func (b *Book) Commit() {
	b.ClearUndo()
	if b.Backend != nil {
		return // the store flushes pending entries with the dirty records
	}
	for n := range b.Pending {
		if b.sink != nil {
			b.sink(b.Pending[n])
		}
		if b.keep {
			b.entries = append(b.entries, b.Pending[n])
		}
	}
	b.Pending = b.Pending[:0]
}

// run applies one event atomically and idempotently.
func (b *Book) run(id, kind string, atMS int64, print uint64, fn func() error) (bool, error) {
	if !CanonicalID(id) || atMS < 0 {
		return false, errors.New("execution: ledger event needs an identity and a non-negative time")
	}
	if b.seen != nil {
		if old, ok := b.seen[id]; ok {
			if old != print {
				return false, fmt.Errorf("%w: %s", ErrEventReused, id)
			}
			return false, nil
		}
	}
	b.Begin(id, kind, atMS)
	if err := fn(); err != nil {
		b.Rollback()
		return false, err
	}
	b.Commit()
	if b.seen != nil {
		b.seen[id] = print
	}
	return true, nil
}

// journaling reports whether anything consumes journal entries: a sink, the in-memory journal or a store.
// Without a consumer the entries are not built (a back-test books fills without paying for a journal).
func (b *Book) journaling() bool { return b.sink != nil || b.keep || b.Backend != nil }

// eventName is the identity of an internal event; it only appears in journal entries, so it is not built
// when nothing consumes the journal.
func (b *Book) eventName(prefix, id string) string {
	if !b.journaling() {
		return prefix
	}
	return prefix + id
}

func (b *Book) Emit(e BookEntry) {
	if !b.journaling() {
		return
	}
	e.EventID, e.Kind, e.AtMS, e.Seq = b.event, b.kind, b.atMS, len(b.Pending)
	b.Pending = append(b.Pending, e)
}

// Journal returns the entries kept in memory (BookOptions.KeepJournal).
func (b *Book) Journal() []BookEntry { return b.entries }

// ---- cash postings ----

// credit adds amount (which may be negative) to settled cash, or to a new unsettled tranche when days > 0
// and the amount is positive.
func (b *Book) Credit(currency string, amount dnum.Dec, days int, calendar string) (settled, unsettled dnum.Dec, err error) {
	if amount.IsZero() {
		return dnum.Zero, dnum.Zero, nil
	}
	c, err := b.cashOf(currency)
	if err != nil {
		return dnum.Zero, dnum.Zero, err
	}
	if days > 0 && amount.IsPositive() {
		if n := len(c.Unsettled); n > 0 && c.Unsettled[n-1].Days == days && c.Unsettled[n-1].Calendar == calendar {
			c.Unsettled[n-1].Amount = c.Unsettled[n-1].Amount.Add(amount)
		} else {
			c.Unsettled = append(c.Unsettled, CashTranche{Amount: amount, Days: days, Calendar: calendar})
		}
		return dnum.Zero, amount, nil
	}
	c.Available = c.Available.Add(amount)
	return amount, dnum.Zero, nil
}

// ---- trades ----

func tradePrint(t *Trade) uint64 {
	h := fnv.New64a()
	h.Write([]byte(t.OrderID))
	h.Write([]byte{0})
	h.Write([]byte(t.Instrument))
	h.Write([]byte{0, byte(t.Offset)})
	h.Write([]byte(t.Side))
	var buf [8]byte
	put := func(v int64) {
		for i := range buf {
			buf[i] = byte(v >> (8 * i))
		}
		h.Write(buf[:])
	}
	put(t.Steps)
	put(t.AtMS)
	// canonical forms: equal values have equal identities whatever exponent they were built with
	putDec := func(d dnum.Dec) {
		d = d.Canonical()
		put(d.CoefficientInt64())
		put(int64(d.Exponent()))
	}
	putDec(t.Price)
	putDec(t.Cost)
	putDec(t.Accrued)
	if t.Fee != nil {
		putDec(t.Fee.Total)
	}
	return h.Sum64()
}

// ApplyTrade books one fill: position buckets, cost basis, realised profit, fees and cash.
//
// Net (one-way) instruments reduce the opposite side first and open the rest. Reductions consume the
// today / yesterday buckets as the fill's offset or the instrument's rule set says (rule.SplitClose). When
// the rules do not know the bucket (CoverKnown is false) the book assumes the oldest quantity goes first
// (yesterday before today), flags the result Assumed and reports in FeeAlt the fee of the other extreme.
//
// Spot-model fills move their full value through cash; proceeds of a sale wait in the unsettled bucket for
// the rule set's settlement cycle. Contract fills move only realised profit and fees.
func (b *Book) ApplyTrade(t Trade) (TradeResult, error) {
	var res TradeResult
	var print uint64
	if b.seen != nil {
		print = tradePrint(&t)
	}
	applied, err := b.run(t.ID, "Trade", t.AtMS, print, func() error { return b.Trade(&t, &res) })
	res.Applied = applied
	return res, err
}

// tradeFlow is the working state of one Book.Trade call shared by its stages.
type tradeFlow struct {
	b                     *Book
	t                     *Trade
	res                   *TradeResult
	bi                    *BookInst
	p                     *Position
	order                 *BookOrder
	state                 *rule.FeeState
	openSide, closeSide   PosSide
	cp                    *SidePosition
	closeSteps, openSteps int64
	cost                  dnum.Dec
	feeCurrency           string
	cashDelta             dnum.Dec // settlement currency, before fees
}

// splitTradeSteps divides a fill into the part that closes the opposite side and the part that opens
// a new one. Hedged accounts with an explicit open offset never close; offsets from Close up close it all.
func splitTradeSteps(offset rule.Offset, hedged bool, steps, closeable int64) (closeSteps, openSteps int64) {
	switch {
	case offset == rule.OffsetOpen && hedged:
		return 0, steps
	case offset >= rule.OffsetClose:
		return steps, 0
	default:
		closeSteps = min(steps, closeable)
		return closeSteps, steps - closeSteps
	}
}

// Trade applies one fill: validate/resolve -> split close/open -> close legs -> open leg -> fees ->
// cash credit -> order bookkeeping -> journal.
func (b *Book) Trade(t *Trade, res *TradeResult) error {
	f, err := b.beginTrade(t, res)
	if err != nil {
		return err
	}
	if f.closeSteps > 0 {
		if err := f.applyClose(); err != nil {
			return err
		}
	}
	if f.openSteps > 0 {
		f.applyOpen()
	}
	f.collectFees()
	settled, unsettled, err := f.settleCash()
	if err != nil {
		return err
	}
	if err := f.updateOrder(); err != nil {
		return err
	}
	f.journal(settled, unsettled)
	return nil
}

// beginTrade validates the fill and resolves the instrument, position, working order and step split.
func (b *Book) beginTrade(t *Trade, res *TradeResult) (*tradeFlow, error) {
	bi, err := b.inst(t.Instrument)
	if err != nil {
		return nil, err
	}
	if t.Steps <= 0 || !t.Price.IsPositive() || t.Side != Buy && t.Side != Sell || t.Cost.IsNegative() || t.Accrued.IsNegative() {
		return nil, errors.New("execution: invalid trade")
	}
	if err := bi.CheckExecutionTime(t.AtMS); err != nil {
		return nil, err
	}
	p, err := b.PositionPtr(bi)
	if err != nil {
		return nil, err
	}
	if p.Closed {
		return nil, fmt.Errorf("%w: %s", ErrPositionClosed, bi.ID)
	}
	if p.Version != bi.Version {
		if p.Long.Total() != 0 || p.Short.Total() != 0 {
			return nil, fmt.Errorf("execution: instrument %s changed version with an open position", bi.ID)
		}
		p.Version, p.Calendar = bi.Version, bi.Calendar
	}
	var order *BookOrder
	if t.OrderID != "" {
		if order, err = b.orderOf(t.OrderID, true); err != nil {
			return nil, err
		}
		if order.Instrument == "" {
			order.Instrument, order.Side = bi.ID, t.Side
		} else if order.Instrument != bi.ID || order.Side != t.Side {
			return nil, errors.New("execution: fill does not match its working order")
		}
	}
	f := &tradeFlow{b: b, t: t, res: res, bi: bi, p: p, order: order, openSide: Long, closeSide: Short, cashDelta: dnum.Zero}
	if t.Side == Sell {
		f.openSide, f.closeSide = Short, Long
	}
	f.cp = p.Side(f.closeSide)
	f.closeSteps, f.openSteps = splitTradeSteps(t.Offset, bi.Hedged(), t.Steps, f.cp.Total())
	if f.closeSteps > f.cp.Total() {
		return nil, fmt.Errorf("%w: %s", ErrExceedsPosition, bi.ID)
	}
	if f.openSteps > 0 && f.openSide == Short && !t.Venue && !bi.ShortAllowed() {
		return nil, rejectRule(bi.ID, rule.NoShort)
	}
	f.cost = t.Cost
	if f.cost.IsZero() {
		f.cost = bi.Notional(t.Steps, t.Price)
	}
	if order != nil {
		f.state = &order.FeeState
	}
	f.feeCurrency = bi.SettlementCurrency
	if t.Fee != nil && t.Fee.Currency != "" {
		f.feeCurrency = t.Fee.Currency
	}
	return f, nil
}

// applyClose consumes the opposite side's buckets leg by leg, realising profit and moving cash.
func (f *tradeFlow) applyClose() error {
	b, t, res, bi, p, order, cp := f.b, f.t, f.res, f.bi, f.p, f.order, f.cp
	closeSteps, closeSide := f.closeSteps, f.closeSide
	if !t.Venue {
		frozenOwn := int64(0)
		if order != nil {
			frozenOwn = order.FrozenSteps
		}
		if closeSteps > cp.Total()-cp.Locked()-(cp.Frozen-frozenOwn) {
			return fmt.Errorf("%w: %s", ErrNotSellable, bi.ID)
		}
	}
	parts, n, assumed, alt, err := b.closeParts(bi, t, cp, closeSteps, f.state)
	if err != nil {
		return err
	}
	res.Assumed = assumed
	total := cp.Total()
	costLeft, accruedLeft := PartOf(f.cost, closeSteps, t.Steps, bi.MoneyScale), PartOf(t.Accrued, closeSteps, t.Steps, bi.MoneyScale)
	basisAll, accruedAll := PartOf(cp.Cost, closeSteps, total, bi.MoneyScale), PartOf(cp.Accrued, closeSteps, total, bi.MoneyScale)
	done := int64(0)
	for k := 0; k < n; k++ {
		part := &parts[k]
		done += part.steps
		// the last part takes the exact remainder so that parts sum to the whole
		value, basis := costLeft, basisAll
		accrued, accruedBasis := accruedLeft, accruedAll
		if done != closeSteps {
			value, basis = PartOf(costLeft, part.steps, closeSteps, bi.MoneyScale), PartOf(basisAll, part.steps, closeSteps, bi.MoneyScale)
			accrued, accruedBasis = PartOf(accruedLeft, part.steps, closeSteps, bi.MoneyScale), PartOf(accruedAll, part.steps, closeSteps, bi.MoneyScale)
			value, basis = dnum.Min(value, costLeft), dnum.Min(basis, basisAll)
		}
		costLeft, basisAll = costLeft.Sub(value), basisAll.Sub(basis)
		accruedLeft, accruedAll = accruedLeft.Sub(accrued), accruedAll.Sub(accruedBasis)
		realized := bi.Pnl(closeSide == Long, basis, value)
		cp.Cost, cp.Accrued = cp.Cost.Sub(basis), cp.Accrued.Sub(accruedBasis)
		cp.Today -= part.today
		cp.Yesterday -= part.yesterday
		leg := TradeLeg{Side: closeSide, Offset: part.offset, Steps: part.steps, Today: -part.today, Yesterday: -part.yesterday, Realized: realized, Fee: part.fee}
		var legCash dnum.Dec
		if bi.IsCashSettled() {
			// full value through cash; interest received (paid) is income, not trading profit
			if closeSide == Long {
				legCash = value.Add(accrued)
			} else {
				legCash = value.Add(accrued).Neg()
			}
			p.Income = p.Income.Add(Signed(closeSide == Long, accrued.Sub(accruedBasis)))
		} else {
			legCash = realized
		}
		f.cashDelta = f.cashDelta.Add(legCash)
		p.Realized = p.Realized.Add(realized)
		res.Realized = res.Realized.Add(realized)
		res.Legs[res.N] = leg
		res.N++
	}
	if cp.Total() == 0 {
		cp.Cost, cp.Accrued, cp.Locks = dnum.Zero, dnum.Zero, nil
	}
	if locked := cp.Locked(); locked > cp.Total() { // a venue fill sold locked quantity
		trimLocks(cp, locked-cp.Total())
	}
	if assumed {
		p.BucketsAssumed = true
		res.FeeAlt = alt
	}
	if order != nil && order.FrozenSteps > 0 {
		release := min(order.FrozenSteps, closeSteps)
		order.FrozenSteps -= release
		cp.Frozen = max(0, cp.Frozen-release)
	}
	return nil
}

// applyOpen adds the opening leg to the same-direction side.
func (f *tradeFlow) applyOpen() {
	b, t, res, bi := f.b, f.t, f.res, f.bi
	openSteps, openSide := f.openSteps, f.openSide
	op := f.p.Side(openSide)
	value := f.cost.Sub(PartOf(f.cost, f.closeSteps, t.Steps, bi.MoneyScale))
	accrued := t.Accrued.Sub(PartOf(t.Accrued, f.closeSteps, t.Steps, bi.MoneyScale))
	offset := rule.OffsetNone
	if bi.usesOffset {
		offset = rule.OffsetOpen
	}
	leg := TradeLeg{Side: openSide, Offset: rule.OffsetOpen, Steps: openSteps, Today: openSteps}
	if t.Fee == nil && bi.Rules != nil {
		leg.Fee = b.ruleFee(bi, t.Side, offset, t.Maker, t.Price.InexactFloat64(), openSteps, t.AtMS, f.state)
	}
	op.Today += openSteps
	op.Cost, op.Accrued = op.Cost.Add(value), op.Accrued.Add(accrued)
	if bi.lockDays > 0 {
		if n := len(op.Locks); n > 0 && op.Locks[n-1].Days == bi.lockDays {
			op.Locks[n-1].Steps += openSteps
		} else {
			op.Locks = append(op.Locks, LockTranche{Steps: openSteps, Days: bi.lockDays})
		}
	}
	if bi.IsCashSettled() {
		if openSide == Long {
			f.cashDelta = f.cashDelta.Sub(value).Sub(accrued)
		} else {
			f.cashDelta = f.cashDelta.Add(value).Add(accrued)
		}
	}
	res.Legs[res.N] = leg
	res.N++
}

// collectFees merges the per-leg fees into res.Fee: venue-reported totals go to the first leg,
// rule fees were computed per leg.
func (f *tradeFlow) collectFees() {
	t, res := f.t, f.res
	if t.Fee != nil {
		res.Legs[0].Fee = *t.Fee
		res.Legs[0].Fee.Currency = f.feeCurrency
	}
	for k := 0; k < res.N; k++ {
		if fee := &res.Legs[k].Fee; !fee.Total.IsZero() || fee.Currency != "" {
			if fee.Currency != "" {
				f.feeCurrency = fee.Currency
			}
			res.Fee.merge(*fee)
		}
	}
	res.Fee.Currency = f.feeCurrency
}

// settleCash charges fees (to the position or to their own currency) and credits the cash movement.
func (f *tradeFlow) settleCash() (settled, unsettled dnum.Dec, err error) {
	b, bi, res := f.b, f.bi, f.res
	if f.feeCurrency == bi.SettlementCurrency {
		f.cashDelta = f.cashDelta.Sub(res.Fee.Total)
		f.p.Fees = f.p.Fees.Add(res.Fee.Total)
	} else if !res.Fee.Total.IsZero() {
		if _, _, err := b.Credit(f.feeCurrency, res.Fee.Total.Neg(), 0, ""); err != nil {
			return settled, unsettled, err
		}
	}
	days := 0
	if bi.IsSpot() {
		days = bi.settle.CashDays
	}
	settled, unsettled, err = b.Credit(bi.SettlementCurrency, f.cashDelta, days, bi.Calendar)
	if err != nil {
		return settled, unsettled, err
	}
	res.Cash, res.Unsettled = f.cashDelta, unsettled
	return settled, unsettled, nil
}

// updateOrder records the fill on its working order and releases the frozen cash it used.
func (f *tradeFlow) updateOrder() error {
	order, t, b := f.order, f.t, f.b
	if order == nil {
		return nil
	}
	order.Filled += t.Steps
	order.Fees.merge(f.res.Fee)
	order.Fees.Currency = f.feeCurrency
	if order.FrozenCash.IsPositive() && f.openSteps > 0 {
		release := order.FrozenCash
		if left := order.Steps - (order.Filled - t.Steps); order.Steps > 0 && left > t.Steps {
			release = PartOf(order.FrozenCash, t.Steps, left, b.scale(order.Currency))
		}
		if err := b.unfreezeCash(order, release); err != nil {
			return err
		}
	}
	return nil
}

// journal emits one entry per leg; cash is carried by the last one.
func (f *tradeFlow) journal(settled, unsettled dnum.Dec) {
	res, t, bi, b := f.res, f.t, f.bi, f.b
	for k := 0; k < res.N && b.journaling(); k++ {
		leg := &res.Legs[k]
		delta := leg.Steps
		if leg.Offset != rule.OffsetOpen {
			delta = -delta
		}
		e := BookEntry{Instrument: bi.ID, Side: leg.Side, Offset: leg.Offset.String(), Steps: delta, Today: leg.Today, Yesterday: leg.Yesterday,
			Price: t.Price, Currency: bi.SettlementCurrency, Realized: leg.Realized}
		if !leg.Fee.Total.IsZero() {
			fee := leg.Fee
			fee.Currency = f.feeCurrency
			e.Fee = &fee
		}
		if k == res.N-1 {
			e.Cash, e.Unsettled = settled, unsettled
			if res.Assumed {
				alt := res.FeeAlt
				e.Assumed, e.FeeAlt = true, &alt
			}
		}
		b.Emit(e)
	}
}

func Signed(positive bool, v dnum.Dec) dnum.Dec {
	if positive {
		return v
	}
	return v.Neg()
}

// partOf is total × n / d truncated at scale; the whole when n == d.
func PartOf(total dnum.Dec, n, d int64, scale int32) dnum.Dec {
	if n == d || total.IsZero() {
		return total
	}
	if n == 0 || d == 0 {
		return dnum.Zero
	}
	return total.MulDivInt(n, d, scale)
}

func trimLocks(p *SidePosition, excess int64) {
	for excess > 0 && len(p.Locks) > 0 {
		last := &p.Locks[len(p.Locks)-1]
		cut := min(excess, last.Steps)
		last.Steps -= cut
		excess -= cut
		if last.Steps == 0 {
			p.Locks = p.Locks[:len(p.Locks)-1]
		}
	}
	if len(p.Locks) == 0 {
		p.Locks = nil
	}
}

type closePart struct {
	offset           rule.Offset
	steps            int64
	today, yesterday int64
	fee              FeeBreakdown
}

// closeParts decides which buckets a reduction of steps consumes and charges each part's fee.
func (b *Book) closeParts(bi *BookInst, t *Trade, cp *SidePosition, steps int64, state *rule.FeeState) (parts [2]closePart, n int, assumed bool, alt dnum.Dec, err error) {
	add := func(offset rule.Offset, fromToday, fromYd int64) {
		if fromToday+fromYd > 0 {
			parts[n] = closePart{offset: offset, steps: fromToday + fromYd, today: fromToday, yesterday: fromYd}
			n++
		}
	}
	short := func(bucket string) error {
		return fmt.Errorf("%w: %s %s", ErrBucketShort, bi.ID, bucket)
	}
	oldestFirst := func(offset rule.Offset) {
		fromYd := min(steps, cp.Yesterday)
		add(offset, 0, fromYd)
		add(offset, steps-fromYd, 0)
	}
	switch {
	case t.Offset == rule.OffsetCloseToday:
		fromToday := min(steps, cp.Today)
		if fromToday < steps && !t.Venue {
			return parts, 0, false, alt, short("today")
		}
		add(rule.OffsetCloseToday, fromToday, 0)
		add(rule.OffsetCloseYesterday, 0, steps-fromToday)
		assumed = fromToday < steps
	case t.Offset == rule.OffsetCloseYesterday:
		fromYd := min(steps, cp.Yesterday)
		if fromYd < steps && !t.Venue {
			return parts, 0, false, alt, short("yesterday")
		}
		add(rule.OffsetCloseYesterday, 0, fromYd)
		add(rule.OffsetCloseToday, steps-fromYd, 0)
		assumed = fromYd < steps
	case bi.Rules == nil:
		oldestFirst(rule.OffsetNone)
	case !bi.coverKnown:
		// One close flag, bucket decided by the exchange and the broker. Assumption: oldest first. The
		// part that must come from today even then is certain and is charged the close-today rate.
		fromYd := min(steps, cp.Yesterday)
		add(rule.OffsetClose, 0, fromYd)
		add(rule.OffsetCloseToday, steps-fromYd, 0)
		lo, hi := bi.Rules.CloseTodayBounds(bi.Quantity(steps), bi.Quantity(cp.Today), bi.Quantity(cp.Yesterday))
		assumed = hi > lo
	default:
		legs, k, why := bi.Rules.SplitClose(bi.Quantity(steps), bi.Quantity(cp.Today), bi.Quantity(cp.Yesterday))
		if why != rule.OK {
			return parts, 0, false, alt, rejectRule(bi.ID, why)
		}
		left := steps
		for i := 0; i < k; i++ {
			q, ok := bi.StepsOf(legs[i].Qty)
			if !ok || q > left {
				return parts, 0, false, alt, errors.New("execution: close split is off the quantity lattice")
			}
			left -= q
			offset := legs[i].Offset
			if legs[i].Send == rule.OffsetNone {
				offset = rule.OffsetNone
			}
			switch legs[i].Offset {
			case rule.OffsetCloseToday:
				add(offset, q, 0)
			case rule.OffsetCloseYesterday:
				add(offset, 0, q)
			default: // no buckets in this market: age out the oldest quantity first
				fromYd := min(q, cp.Yesterday)
				add(offset, q-fromYd, fromYd)
			}
		}
		if left != 0 {
			return parts, 0, false, alt, errors.New("execution: close split does not cover the reduction")
		}
	}
	if t.Fee != nil || bi.Rules == nil {
		return parts, n, assumed, alt, nil
	}
	price := t.Price.InexactFloat64()
	if assumed && !bi.coverKnown {
		// the other extreme: today's position consumed first
		var scratch rule.FeeState
		if state != nil {
			scratch = *state
		}
		fromToday := min(steps, cp.Today)
		a := b.ruleFee(bi, t.Side, rule.OffsetCloseToday, t.Maker, price, fromToday, t.AtMS, &scratch)
		if rest := steps - fromToday; rest > 0 {
			r := b.ruleFee(bi, t.Side, rule.OffsetClose, t.Maker, price, rest, t.AtMS, &scratch)
			a.merge(r)
		}
		alt = a.Total
	}
	for i := 0; i < n; i++ {
		offset := parts[i].offset
		if !bi.usesOffset {
			offset = rule.OffsetNone
		}
		parts[i].fee = b.ruleFee(bi, t.Side, offset, t.Maker, price, parts[i].steps, t.AtMS, state)
	}
	return parts, n, assumed, alt, nil
}

// ruleFee charges one fill part through the rule set, itemised and rounded to the fee currency's scale.
func (b *Book) ruleFee(bi *BookInst, side OrderSide, offset rule.Offset, maker bool, price float64, steps int64, atMS int64, state *rule.FeeState) FeeBreakdown {
	var out FeeBreakdown
	if steps <= 0 {
		return out
	}
	rs := rule.Buy
	if side == Sell {
		rs = rule.Sell
	}
	res := bi.rulesAtTime(atMS).Fee(rule.Fill{Side: rs, Offset: offset, Maker: maker, Price: price, Qty: float64(steps) * bi.stepF, TimeMS: atMS}, state)
	out.Currency = res.Currency
	scale := b.scale(res.Currency)
	for i := 0; i < res.N; i++ {
		if res.Items[i].Amount != 0 {
			out.add(res.Items[i].Type, dnum.NewFromFloat(res.Items[i].Amount).Round(scale))
		}
	}
	return out
}

// instrumentFee is the rule set's itemised fee of one fill at the instrument's own money scale, for
// matchers that work without a Book.
func InstrumentFee(inst Instrument, side OrderSide, offset rule.Offset, maker bool, price float64, steps, atMS int64, state *rule.FeeState) FeeBreakdown {
	var out FeeBreakdown
	rs := rule.Buy
	if side == Sell {
		rs = rule.Sell
	}
	res := inst.rulesAtTime(atMS).Fee(rule.Fill{Side: rs, Offset: offset, Maker: maker, Price: price, Qty: inst.Quantity(steps), TimeMS: atMS}, state)
	out.Currency = res.Currency
	for i := 0; i < res.N; i++ {
		if res.Items[i].Amount != 0 {
			out.add(res.Items[i].Type, dnum.NewFromFloat(res.Items[i].Amount).Round(inst.MoneyScale))
		}
	}
	return out
}

func (b *Book) unfreezeCash(order *BookOrder, amount dnum.Dec) error {
	amount = dnum.Min(amount, order.FrozenCash)
	if !amount.IsPositive() {
		return nil
	}
	c, err := b.cashOf(order.Currency)
	if err != nil {
		return err
	}
	c.Frozen = dnum.Max(dnum.Zero, c.Frozen.Sub(amount))
	order.FrozenCash = order.FrozenCash.Sub(amount)
	return nil
}

// ---- read access ----

// Position returns a copy of the holding of an instrument (zero value when there is none).
func (b *Book) Position(instrument string) Position {
	if p, ok := b.Pos[instrument]; ok {
		return p.Clone()
	}
	return Position{Instrument: instrument}
}

// Sides returns the long and short holding of an instrument (zero values when there is none) without cloning
// the position: the Locks slices alias the book's and must not be modified or retained. Per-bar readers use it.
func (b *Book) Sides(instrument string) (long, short SidePosition) {
	if p, ok := b.Pos[instrument]; ok {
		return p.Long, p.Short
	}
	return SidePosition{}, SidePosition{}
}

// Holds reports whether the instrument has a non-flat position on either side. It copies nothing.
func (b *Book) Holds(instrument string) bool {
	p, ok := b.Pos[instrument]
	return ok && (p.Long.Total() != 0 || p.Short.Total() != 0)
}

// Cash returns a copy of the cash of a currency.
func (b *Book) Cash(currency string) CashAccount {
	if c, ok := b.CashByCurrency[currency]; ok {
		return c.Clone()
	}
	return CashAccount{Currency: currency}
}

// Order returns the ledger state of a working order.
func (b *Book) Order(id string) (BookOrder, bool) {
	if o, ok := b.Orders[id]; ok {
		return *o, true
	}
	return BookOrder{}, false
}

// TradingDay is the last trading day rolled for a calendar (0 before the first roll).
func (b *Book) TradingDay(calendar string) int32 { return b.Days[calendar] }

// Snapshot returns the complete state in a deterministic order.
func (b *Book) Snapshot() BookSnapshot {
	s := BookSnapshot{Base: b.base, Days: map[string]int32{}}
	for _, k := range SortedKeys(b.CashByCurrency) {
		s.Cash = append(s.Cash, b.CashByCurrency[k].Clone())
	}
	for _, k := range SortedKeys(b.Pos) {
		s.Positions = append(s.Positions, b.Pos[k].Clone())
	}
	for _, k := range SortedKeys(b.Orders) {
		s.Orders = append(s.Orders, *b.Orders[k])
	}
	for _, k := range SortedKeys(b.Recv) {
		s.Receivables = append(s.Receivables, *b.Recv[k])
	}
	for k, v := range b.Days {
		s.Days[k] = v
	}
	if b.seen != nil {
		s.Events = make(map[string]uint64, len(b.seen))
		for k, v := range b.seen {
			s.Events[k] = v
		}
	}
	return s
}

// RestoreBook rebuilds an in-memory ledger from a snapshot. Instruments are re-bound by identity and
// version: every position must find its descriptor among instruments.
func RestoreBook(s BookSnapshot, opt BookOptions, instruments ...Instrument) (*Book, error) {
	opt.Base = s.Base
	b, err := NewBook(opt)
	if err != nil {
		return nil, err
	}
	if err := b.Register(instruments...); err != nil {
		return nil, err
	}
	for n := range s.Cash {
		c := s.Cash[n].Clone()
		b.CashByCurrency[c.Currency] = &c
	}
	for n := range s.Positions {
		p := s.Positions[n].Clone()
		bi, ok := b.Insts[p.Instrument]
		if !ok || bi.Version != p.Version {
			return nil, fmt.Errorf("%w: %s (stored version %s)", ErrUnknownInstrument, p.Instrument, p.Version)
		}
		b.Pos[p.Instrument] = &p
	}
	for n := range s.Orders {
		o := s.Orders[n]
		b.Orders[o.ID] = &o
	}
	for n := range s.Receivables {
		r := s.Receivables[n]
		b.Recv[r.ID] = &r
	}
	for k, v := range s.Days {
		b.Days[k] = v
	}
	if b.seen != nil {
		for k, v := range s.Events {
			b.seen[k] = v
		}
	}
	return b, nil
}
