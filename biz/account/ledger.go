package account

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// AccountLedger is the cash, position and fee book of one simulated account (back-test, dry run without a
// venue): an in-memory ledger.Book driven by the instruments' rule sets, plus what binds it to the
// runtime — instrument registration from the catalog, raw valuation marks from the bars, an FX provider, and
// the settlement event emitter shared with live execution.
//
// The Book is the source of truth of the account: VenueBalances is a read view over it and InOutOrder records
// take their quantities, fees and currencies from the results the ledger returns. Order admission and sizing
// go through Book.CheckOrder, fills through Book.ApplyTrade keyed by the order, account value through
// Book.Value and liquidation through the maintenance margin of the rule sets.
//
// It is not safe for concurrent use: the simulated order manager serialises access.
type AccountLedger struct {
	account string
	base    string
	book    *ledger.Book
	Symbols *ormCatalog.Catalog
	ctx     context.Context // runtime lifetime the lazy catalog/series reads of an instrument registration run under
	prices  *marketstate.PriceState
	Insts   map[int32]*LedgerInst
	ByID    map[string]*LedgerInst
	Order   []*LedgerInst // registration order
	// fallback lists the instruments whose mark is the runtime's last bar price (ledgerInst.fallback).
	fallback []*LedgerInst
	emitter  *ledger.SettleEmitter
	fx       *ledgerFX
	// withdrawn is cash taken out of trading (WithdrawLegal): no longer in the Book, still the owner's.
	withdrawn map[string]dnum.Dec
	deposits  int
	tradeSeq  uint64
	// releases are the funds (base currency) freed by exits booked ahead of the entry being checked, with the time
	// of the exit; entryAsOfMS is the fill time of that entry (0: not checking a simulated entry). See NoteRelease.
	releases     []fundRelease
	maxReleaseMS int64
	maxObsMS     int64 // the latest bar end observed for any instrument
	entryAsOfMS  int64

	// ver changes with every ledger or mark change; value caches Book.Value for valVer.
	Ver       uint64
	valVer    uint64
	valPriced bool // the cached value converted a currency through a price source
	// freeVer/free/freeOK cache FreeFunds for ver; freePriced is set when it used a rate from a price source.
	freeVer    uint64
	free       float64
	freeOK     bool
	freePriced bool
	value      ledger.AccountValue
	valErr     error
	lastGood   ledger.AccountValue
	warned     map[string]bool
	logf       func(msg string, fields ...any)

	// onEvent observes every settlement event applied to the book (the order manager restates its orders).
	OnEvent func(ev ledger.BookEvent, res ledger.EventResult)
	// margined counts instruments registered with a margin (non-cash) model: accounts without one are never
	// liquidated and skip the per-bar check.
	margined int
	// isolatedMode says whether the contracts of an instrument run in isolated margin (config margin_mode); nil =
	// cross. isolated counts the registered isolated instruments: only then the per-position checks run.
	isolatedMode func(ins *orm.Instrument) bool
	Isolated     int
	// clockMS is the latest time the ledger was asked about due settlement events (the start of the bar being
	// processed): an instrument registered later starts its calendar there.
	ClockMS int64
	// bondFacts supplies the stored terms of a bond instrument (the bond_info series); nil reads them from the
	// default series store. bonds counts registered bonds: they get the valuation time on every clock step.
	bondFacts func(ins *orm.Instrument) (refdata.BondFacts, bool, error)
	bonds     int
}

// ledgerInst is a catalog instrument registered in the ledger.
type LedgerInst struct {
	Sid   int32
	Id    string // ledger identity: the decimal sid
	Ins   *orm.Instrument
	Inst  ledger.Instrument
	Rules *rule.RuleSet
	Step  float64
	Cash  bool // fully paid (spot model): no margin, never liquidated
	// isolated: the position reserves its own margin from the cash and is liquidated alone (margin_mode isolated).
	Isolated bool
	Settle   string
	Cal      *calendar.Calendar
	calID    string
	// leverage is the leverage of the last order that opened a position: the initial margin of the
	// position is computed with it (0 = the rule's default).
	leverage float64
	// marks are the last observed closes with the time they were observed (oldest first, at most markHistLen);
	// the ledger values a simulated fill with the closes known at the fill time (AccountLedger.markCorrection).
	marks    []markObs
	closeRef *float64 // the emitter's last observed close of the instrument (SettleEmitter.CloseRef)
	// fallback is set while the instrument has no observed close: its mark is the runtime's last bar price, which
	// moves (or appears) without the ledger being told, so Value reports it to the book (l.fallback).
	fallback bool
	markF    float64 // last mark handed to the book
	// advMark is the adverse intrabar price the liquidation test of the current bar values the position at
	// (LiquidationDueIntrabar); 0 outside that test.
	advMark float64
	markD   dnum.Dec
	// factor is the adjustment factor of the instrument's last fed bar (fed price = raw price x factor).
	Factor float64
	// funded holds the funding settlement times already scheduled.
	funded map[int64]struct{}
	// bond is the bond's terms; under is the registration of an option's underlying (its price fixes the
	// payoff and the short margin).
	bond  *ledger.BondTerms
	under *LedgerInst
}

// LedgerBalance is the cash of one currency of a simulated account.
type LedgerBalance struct {
	Free       float64 // settled cash less the margin committed in this currency
	Margin     float64 // initial margin of the margined positions settled in this currency
	Unsettled  float64 // cash not settled yet (T+N proceeds) and declared receivables
	Unrealized float64 // open profit of the margined positions settled in this currency
	Withdrawn  float64
}

// RejectFXUnavailable is the rejection code of an order that cannot be sized or funded because a currency
// conversion rate is not known.
const RejectFXUnavailable = strat.RejectFXUnavailable

// RejectValueUnavailable is the rejection code of a margined order when the account cannot be valued
// (a missing mark or conversion rate).
const RejectValueUnavailable = strat.RejectValueUnavailable

// Calendar id the ledger uses for instruments that trade around the clock.
const LedgerFullDayCalendar = "24x7"

func newAccountLedger(account, base string) (*AccountLedger, error) {
	if base == "" {
		return nil, errors.New("account ledger needs a base currency (config base_currency)")
	}
	book, err := ledger.NewBook(ledger.BookOptions{Base: base, NoDedup: true})
	if err != nil {
		return nil, err
	}
	book.TrackMarks()
	l := &AccountLedger{account: account, base: base, book: book,
		Insts: map[int32]*LedgerInst{}, ByID: map[string]*LedgerInst{}, withdrawn: map[string]dnum.Dec{},
		warned: map[string]bool{}, fx: &ledgerFX{}}
	l.emitter = ledger.NewSettleEmitter()
	l.emitter.Fixing = l.fixing
	l.emitter.Holdings = func(id string) (int64, int64) {
		p := l.book.Position(id)
		return p.Long.Total(), p.Short.Total()
	}
	l.emitter.Skipped = func(kind ledger.EventKind, id string, atMS int64, reason string) {
		l.warnOnce("skip:"+string(kind)+":"+id, "settlement event skipped", "kind", string(kind), "instrument", l.symbolOf(id), "reason", reason)
	}
	return l, nil
}

// bind attaches the runtime the ledger reads: the instrument catalog, the prices its FX provider uses and
// the logger of its warnings.
func (l *AccountLedger) Bind(ctx context.Context, symbols *ormCatalog.Catalog, prices *marketstate.PriceState, fx *ledgerFX, logf func(string, ...any)) {
	l.ctx, l.Symbols, l.prices, l.logf = ctx, symbols, prices, logf
	if fx != nil {
		l.fx = fx
	}
	l.Ver++
}

func (l *AccountLedger) warnOnce(key, msg string, fields ...any) {
	if l.warned[key] {
		return
	}
	l.warned[key] = true
	if l.logf != nil {
		l.logf(msg, fields...)
	}
}

// Base is the account's base currency.
func (l *AccountLedger) Base() string { return l.base }

// Book exposes the ledger for reading (tests, reports). Callers must not mutate it.
func (l *AccountLedger) Book() *ledger.Book { return l.book }

// Emitter is the settlement event emitter of the account.
func (l *AccountLedger) Emitter() *ledger.SettleEmitter { return l.emitter }

// Deposit credits cash to the account.
func (l *AccountLedger) Deposit(currency string, amount float64, atMS int64) error {
	if !(amount > 0) {
		return nil
	}
	l.deposits++
	_, err := l.book.Apply(ledger.BookEvent{ID: "dep:" + strconv.Itoa(l.deposits), Kind: ledger.EventDeposit, AtMS: max(atMS, 0),
		Currency: currency, Amount: dnum.NewFromFloat(amount)})
	l.Ver++
	return err
}

// Withdraw moves cash out of trading; it stays part of the owner's total (VenueBalances.GetWithdrawLegal).
func (l *AccountLedger) Withdraw(currency string, amount float64, atMS int64) error {
	if !(amount > 0) {
		return nil
	}
	l.deposits++
	amt := dnum.NewFromFloat(amount)
	if _, err := l.book.Apply(ledger.BookEvent{ID: "wd:" + strconv.Itoa(l.deposits), Kind: ledger.EventWithdraw, AtMS: max(atMS, 0),
		Currency: currency, Amount: amt}); err != nil {
		return err
	}
	l.withdrawn[currency] = l.withdrawn[currency].Add(amt)
	l.Ver++
	return nil
}

// withdrawnBase is the withdrawn cash in the base currency (currencies without a rate are left out).
func (l *AccountLedger) withdrawnBase() float64 {
	total := 0.0
	for currency, amount := range l.withdrawn {
		if rate, ok := l.Rate(currency, l.base); ok {
			total += amount.InexactFloat64() * rate
		}
	}
	return total
}

// Reset empties the account (a new run, or a recharge after liquidation) and keeps the registered
// instruments.
func (l *AccountLedger) Reset() error {
	book, err := ledger.NewBook(ledger.BookOptions{Base: l.base, NoDedup: true})
	if err != nil {
		return err
	}
	book.TrackMarks()
	for _, li := range l.Order {
		if err := book.Register(li.Inst); err != nil {
			return err
		}
	}
	l.book = book
	l.withdrawn = map[string]dnum.Dec{}
	l.lastGood = ledger.AccountValue{}
	l.Ver++
	return nil
}

// moneyScaleOf is the number of decimals the ledger keeps for an instrument's settlement currency: enough
// for the value of the smallest price step on the smallest quantity step, between 8 and 12 (2 to 12 for
// whole-unit, fully paid instruments).
func MoneyScaleOf(rs *rule.RuleSet) int32 {
	sizing := rs.Sizing()
	tick := sizing.Tick
	for _, band := range sizing.Ticks {
		if band.Tick > 0 && (tick <= 0 || band.Tick < tick) {
			tick = band.Tick
		}
	}
	step := sizing.QtyStep
	if !(step > 0) {
		step = sizing.Lot
	}
	scale := int32(8)
	if rs.Margin().Mode == "cash" && step >= 1 && !rs.Inverse() {
		scale = 2
	}
	if tick > 0 && step > 0 {
		unit := tick * step * rs.Multiplier()
		for scale < 12 && unit < math.Pow10(-int(scale)) {
			scale++
		}
	}
	if rs.Inverse() {
		scale = 12
	}
	return scale
}

// rulesAt is the rule set of li in force at atMS: the dated version of a backtest with rule history, else the
// rules the instrument was registered with.
func (l *AccountLedger) RulesAt(li *LedgerInst, atMS int64) *rule.RuleSet {
	if atMS > 0 && l.Symbols != nil && l.Symbols.HasRuleHistory() {
		if rs, err := l.Symbols.RuleSetAt(li.Sid, atMS); err == nil && rs != nil {
			return rs
		}
	}
	return li.Rules
}

// Instrument returns the ledger registration of a catalog instrument, creating it on first use: the
// instrument's rule set gives its units, valuation, fees, margin and settlement, its calendar the trading
// days.
func (l *AccountLedger) Instrument(sid int32) (*LedgerInst, error) {
	if li := l.Insts[sid]; li != nil {
		return li, nil
	}
	if l.Symbols == nil {
		return nil, errors.New("account ledger needs the instrument catalog")
	}
	ins := l.Symbols.BySID(sid)
	if ins == nil {
		return nil, fmt.Errorf("account ledger: sid %d is not in the instrument catalog", sid)
	}
	rs, err := l.Symbols.RuleSet(sid)
	if err != nil {
		return nil, fmt.Errorf("account ledger: %s: %w", ins.Symbol, err)
	}
	id := strconv.FormatInt(int64(sid), 10)
	cal := l.Symbols.Calendar(ins)
	if cal == nil {
		cal = calendar.FullDay
	}
	calID := ins.CalendarID
	if cal.Is24x7() || calID == "" {
		calID = LedgerFullDayCalendar
	}
	spec := ledger.InstrumentSpec{ID: id, Rules: rs, MoneyScale: MoneyScaleOf(rs), ExpiryMS: ins.Expiry, Calendar: calID}
	if l.Symbols.HasRuleHistory() {
		// a backtest with dated rule versions: orders are checked against the rules of their own time
		if spec.History, err = l.Symbols.RuleSetsOf(sid); err != nil {
			return nil, fmt.Errorf("account ledger: %s: %w", ins.Symbol, err)
		}
		symbols := l.Symbols
		spec.RulesAt = func(atMS int64) *rule.RuleSet {
			if at, err := symbols.RuleSetAt(sid, atMS); err == nil {
				return at
			}
			return nil
		}
	}
	var under *LedgerInst
	if ins.Kind == orm.KindOption {
		if under, err = l.optionTerms(ins, &spec); err != nil {
			return nil, fmt.Errorf("account ledger: %s: %w", ins.Symbol, err)
		}
	}
	if ins.Asset == banexg.AssetBond {
		if spec.Bond, err = l.bondTerms(ins); err != nil {
			return nil, fmt.Errorf("account ledger: %s: %w", ins.Symbol, err)
		}
	}
	inst, err := ledger.NewInstrument(spec)
	if err != nil {
		return nil, fmt.Errorf("account ledger: %s: %w", ins.Symbol, err)
	}
	if err := l.book.Register(inst); err != nil {
		return nil, err
	}
	li := &LedgerInst{Sid: sid, Id: id, Ins: ins, Inst: inst, Rules: rs, Step: inst.QuantityStep.InexactFloat64(),
		Cash: inst.IsCashSettled() && !(inst.IsOption() && inst.ShortAllowed()), Settle: inst.SettlementCurrency, Cal: cal, calID: calID,
		bond: inst.Bond, under: under}
	if li.bond != nil {
		l.bonds++
	}
	l.Insts[sid], l.ByID[id] = li, li
	l.Order = append(l.Order, li)
	if !li.Cash {
		l.margined++
		if l.isolatedMode != nil && li.bond == nil && li.under == nil && !inst.IsOption() && l.isolatedMode(ins) {
			li.Isolated = true
			l.Isolated++
		}
	}
	l.emitter.Track(ledger.SettleInstrument{ID: id, CalendarID: calID, Calendar: cal, Rules: rs, ExpiryMS: inst.ExpiryMS, DelistMS: ins.DelistMs,
		Bond: inst.Bond, Option: inst.Option})
	li.closeRef = l.emitter.CloseRef(id)
	if l.ClockMS > 0 {
		// Establish the trading day of the instrument's calendar now, before its first fill. An instrument is
		// registered by its first order, after the bar's settlement events were applied: without this the
		// calendar's first day roll would come at a later bar and age a position opened today (releasing a
		// T+N sell lock and turning today's position into yesterday's on the day it was opened).
		if err := l.emitter.Advance(l.ClockMS, l.applyEvent); err != nil {
			return nil, fmt.Errorf("account ledger: %s: %w", ins.Symbol, err)
		}
	}
	return li, nil
}

// Lookup returns the registration of sid when the ledger already has it.
func (l *AccountLedger) Lookup(sid int32) *LedgerInst { return l.Insts[sid] }

// Mark implements ledger.Marks: the last raw close the ledger observed for the instrument, else the
// runtime's last bar price.
func (l *AccountLedger) Mark(id string) (dnum.Dec, bool) {
	li := l.ByID[id]
	if li == nil {
		return dnum.Zero, false
	}
	p := l.markOf(li)
	if !(p > 0) {
		return dnum.Zero, false
	}
	if p != li.markF {
		li.markF, li.markD = p, dnum.NewFromFloat(p)
	}
	return li.markD, true
}

func (l *AccountLedger) markOf(li *LedgerInst) float64 {
	if li.advMark > 0 {
		return li.advMark
	}
	if li.closeRef != nil {
		if p := *li.closeRef; p > 0 {
			return p
		}
	} else if p := l.emitter.LastPrice(li.Id); p > 0 {
		return p
	}
	if l.prices != nil {
		// the price the runtime holds moves (or appears) without the ledger being told
		if !li.fallback {
			li.fallback = true
			l.fallback = append(l.fallback, li)
		}
		if p := l.prices.GetLastBarPriceAt(li.Ins.ID); p > 0 {
			return p
		}
	}
	return 0
}

// moveFallbackMarks tells the book that the marks taken from the runtime's last bar price may have moved, and
// drops the instruments that have an observed close since.
func (l *AccountLedger) moveFallbackMarks() {
	kept := l.fallback[:0]
	for _, li := range l.fallback {
		if !li.fallback {
			continue
		}
		l.book.MarkMoved(li.Id)
		kept = append(kept, li)
	}
	clear(l.fallback[len(kept):])
	l.fallback = kept
}

// Value prices the account in its base currency. The result is cached until the ledger or the marks change.
// An unavailable value (a missing mark or FX rate) is reported as such, with what is missing; it is never 0.
func (l *AccountLedger) Value() (ledger.AccountValue, error) {
	if l.valVer == l.Ver && l.Ver != 0 {
		return l.value, l.valErr
	}
	l.fx.priced = false
	if len(l.fallback) > 0 {
		l.moveFallbackMarks()
	}
	v, err := l.book.Value(l, l.fx)
	l.valPriced = l.fx.priced
	l.value, l.valErr, l.valVer = v, err, l.Ver
	if err == nil {
		if v.Available {
			l.lastGood = v
		} else {
			for _, pair := range v.MissingRates {
				l.warnOnce("fx:"+pair, "account value unavailable: no conversion rate (add the pair's data or fx_rates)", "pair", pair)
			}
			for _, id := range v.MissingMarks {
				l.warnOnce("mark:"+id, "account value unavailable: no mark price", "instrument", l.symbolOf(id))
			}
		}
	}
	return v, err
}

// valueOrLast is Value, or the last available value while the current one is unavailable (displays and
// equity curves; decisions use Value).
func (l *AccountLedger) valueOrLast() ledger.AccountValue {
	if v, err := l.Value(); err == nil && v.Available {
		return v
	}
	return l.lastGood
}

func (l *AccountLedger) symbolOf(id string) string {
	if li := l.ByID[id]; li != nil {
		return li.Ins.Symbol
	}
	return id
}

// Rate converts through the ledger's FX provider; ok is false when the rate is not known.
func (l *AccountLedger) Rate(from, to string) (float64, bool) {
	if from == to {
		return 1, true
	}
	return l.fx.rate(from, to)
}

// OpenPositions lists the symbols the ledger holds a position in, in registration order.
func (l *AccountLedger) OpenPositions() []string {
	var res []string
	for _, li := range l.Order {
		if l.book.Holds(li.Id) {
			res = append(res, li.Ins.Symbol)
		}
	}
	return res
}

// exposure sums, per settlement currency, the initial margin and open profit of the margined positions and,
// in the base currency, the market value of the fully paid holdings. ok is false when a mark is missing.
func (l *AccountLedger) exposure(each func(li *LedgerInst, margin, unrealized, held float64)) bool {
	ok := true
	for _, li := range l.Order {
		posLong, posShort := l.book.Sides(li.Id)
		long, short := posLong.Total(), posShort.Total()
		if long == 0 && short == 0 {
			continue
		}
		mark := l.markOf(li)
		if !(mark > 0) {
			ok = false
			continue
		}
		margin, unrealized, held := positionExposure(li, posLong, posShort, mark)
		each(li, margin, unrealized, held)
	}
	return ok
}

// positionMarginAtCost is the initial margin of a linear position valued at the price it was opened at (open
// profit 0); cur is the current mark, from which the entry price is derived through the position's cost.
func positionMarginAtCost(li *LedgerInst, posLong, posShort ledger.SidePosition, cur float64) float64 {
	margin := 0.0
	for k, sp := range [2]ledger.SidePosition{posLong, posShort} {
		steps := sp.Total()
		if steps == 0 {
			continue
		}
		side := rule.Buy
		if k == 1 {
			side = rule.Sell
		}
		qty := li.Inst.Quantity(steps)
		value := li.Rules.Notional(cur, qty)
		cost := sp.Cost.InexactFloat64()
		if !(value > 0) || !(cost > 0) {
			continue
		}
		margin += li.Rules.InitMargin(side, cur*cost/value, qty, li.leverage)
	}
	return margin
}

// positionExposure is the initial margin, open profit and fully paid holding of the position of li valued at mark.
func positionExposure(li *LedgerInst, posLong, posShort ledger.SidePosition, mark float64) (margin, unrealized, held float64) {
	long, short := posLong.Total(), posShort.Total()
	for k, steps := range [2]int64{long, short} {
		if steps == 0 {
			continue
		}
		side, sp := rule.Buy, posLong
		if k == 1 {
			side, sp = rule.Sell, posShort
		}
		qty := li.Inst.Quantity(steps)
		value := li.Rules.Notional(mark, qty)
		if li.Cash {
			held += float64(side) * value
			continue
		}
		cost := sp.Cost.InexactFloat64()
		if li.Isolated {
			// the margin reserved when the position was opened: it does not follow the mark
			margin += li.reservedMargin(side, cost, qty)
		} else {
			margin += li.Rules.InitMargin(side, mark, qty, li.leverage)
		}
		if li.Rules.Inverse() {
			unrealized += float64(side) * (cost - value)
		} else {
			unrealized += float64(side) * (value - cost)
		}
	}
	return
}

// FreeFunds is what the account can still commit to new positions, in the base currency: its equity less the
// market value of fully paid holdings and the initial margin of margined positions (at each position's
// leverage). Margin is pooled across currencies at the FX provider's rates. ok is false when the account
// cannot be valued; the amount is then the last known one.
//
// Isolated positions (margin_mode isolated) reserve the margin they were opened with and their unrealised
// profit or loss is left out: free funds = cash - reserved margins (+ the unrealised result of cross positions).
func (l *AccountLedger) FreeFunds() (float64, bool) {
	if l.freeVer == l.Ver && l.Ver != 0 {
		return l.free, l.freeOK
	}
	v, err := l.Value()
	ok := err == nil && v.Available
	if !ok {
		v = l.lastGood
	}
	free := v.Equity.InexactFloat64()
	l.fx.priced = false
	if !l.exposure(func(li *LedgerInst, margin, unrealized, held float64) {
		rate, known := l.Rate(li.Settle, l.base)
		if !known {
			ok = false
			return
		}
		free -= (margin + held) * rate
		if li.Isolated {
			// the open profit or loss of an isolated position is neither spendable nor charged until it closes
			free -= unrealized * rate
		}
	}) {
		ok = false
	}
	l.freeVer, l.free, l.freeOK, l.freePriced = l.Ver, free, ok, l.fx.priced
	return free, ok
}

// pendingEntry reports whether od is an entry still waiting for its fill: created, not filled, not ended.
func pendingEntry(od *ormo.InOutOrder) bool {
	return od != nil && od.IOrder != nil && od.Enter != nil && od.Status == ormo.InOutStatusInit &&
		od.ExitTag == "" && od.Enter.Filled == 0
}

// PendingEntryNeed is the funds the entries in orders still waiting for their fill would commit, in the base
// currency: each one's initial margin (full value of a fully paid instrument) plus its entry fee, sized and
// priced as the fill will (explicit Amount, or LegalCost at the limit / creation price). It is derived from
// the order list, so a fill, rejection or cancellation releases the reservation by itself. An order the ledger
// cannot price or size reserves nothing.
func (l *AccountLedger) PendingEntryNeed(orders []*ormo.InOutOrder) float64 {
	var total float64
	for _, od := range orders {
		if !pendingEntry(od) {
			continue
		}
		li, err := l.Instrument(int32(od.Sid))
		if err != nil {
			continue
		}
		price := od.Enter.Price
		if !(price > 0) {
			price = od.InitPrice
		}
		price = li.RawPrice(price)
		if !(price > 0) {
			continue
		}
		buy := !od.Short
		qty := od.Enter.Amount
		if qty == 0 {
			var rej *ledger.OrderRejection
			if qty, rej = l.QtyFromCost(li, buy, od.GetInfoFloat64(ormo.OdInfoLegalCost), price, od.Leverage); rej != nil {
				continue
			}
		}
		maker := strings.Contains(od.Enter.OrderType, banexg.OdTypeLimit)
		need := l.entryNeed(li, buy, qty, price, od.Leverage, maker)
		if rate, ok := l.Rate(li.Settle, l.base); ok && need > 0 {
			total += need * rate
		}
	}
	return total
}

// PendingEntryFits reports whether od, a new entry that will wait for its fill, can be paid on top of the entries
// already waiting (others): its initial margin plus entry fee, priced as PendingEntryNeed does, must fit the free
// funds minus theirs. need and funds are in the base currency. A fully paid instrument is checked against the
// same free funds (cash is not tracked per currency here). Unpriced or unvalued orders fit: nothing is known to
// refuse them on.
func (l *AccountLedger) PendingEntryFits(od *ormo.InOutOrder, others []*ormo.InOutOrder) (fits bool, need, funds float64) {
	need = l.pendingNeedOf(od)
	// a netting instrument with round trips against the order: margin is frozen only for what it can add (see
	// CheckEntry)
	released := 0.0
	if li := l.Insts[int32(od.Sid)]; li != nil && !li.Cash && li.nets() && need > 0 {
		book := NetBookOf(others, od.Sid, od.Short)
		if qty := l.pendingQty(li, od); book.Opposite > li.Step/2 && qty > 0 {
			if book.Same+qty <= book.Opposite+li.Step/2 {
				return true, 0, 0
			}
			if rate, ok := l.Rate(li.Settle, l.base); ok {
				released = l.netMargin(li) * rate
				need *= (book.Same + qty) / qty
			}
		}
	}
	if !(need > 0) {
		return true, 0, 0
	}
	free, ok := l.FreeFunds()
	if !ok {
		return true, need, 0
	}
	funds = free + released - l.PendingEntryNeed(others)
	return need <= funds*(1+1e-12), need, funds
}

// pendingQty is the quantity a waiting entry will ask for (0 when it cannot be sized).
func (l *AccountLedger) pendingQty(li *LedgerInst, od *ormo.InOutOrder) float64 {
	if od.Enter.Amount > 0 {
		return od.Enter.Amount
	}
	price := od.Enter.Price
	if !(price > 0) {
		price = od.InitPrice
	}
	if price = li.RawPrice(price); !(price > 0) {
		return 0
	}
	qty, rej := l.QtyFromCost(li, !od.Short, od.GetInfoFloat64(ormo.OdInfoLegalCost), price, od.Leverage)
	if rej != nil {
		return 0
	}
	return qty
}

// pendingNeedOf is PendingEntryNeed of one order that is not yet in a pending state.
func (l *AccountLedger) pendingNeedOf(od *ormo.InOutOrder) float64 {
	return l.PendingEntryNeed([]*ormo.InOutOrder{od})
}

// Balances is the cash of every currency of the account.
func (l *AccountLedger) Balances() map[string]LedgerBalance {
	res := map[string]LedgerBalance{}
	for _, currency := range l.book.Currencies() {
		c := l.book.Cash(currency)
		b := res[currency]
		b.Free = c.Available.InexactFloat64()
		b.Unsettled = c.UnsettledTotal().Add(c.Receivable).InexactFloat64()
		res[currency] = b
	}
	l.exposure(func(li *LedgerInst, margin, unrealized, _ float64) {
		b := res[li.Settle]
		b.Margin += margin
		b.Free -= margin
		b.Unrealized += unrealized
		res[li.Settle] = b
	})
	for currency, amount := range l.withdrawn {
		b := res[currency]
		b.Withdrawn = amount.InexactFloat64()
		res[currency] = b
	}
	return res
}

// ledgerFX converts currencies for an account: fixed configured rates first (config fx_rates), then the last
// price of an instrument of the catalog quoting the pair, direct or inverse (a fully paid instrument is
// preferred over a contract). A pair without a known rate is unavailable; nothing is assumed about any
// currency.
type ledgerFX struct {
	symbols *ormCatalog.Catalog
	prices  *marketstate.PriceState
	fixed   map[string]float64
	// pairs caches the instrument that prices a currency pair ("" = none found yet).
	pairs map[string]fxSource
	// priced is set when a rate had to come from prices or series (not a fixed rate): the last valuation then
	// depends on bars of instruments the account does not trade.
	priced bool
	// Series, when set, supplies a rate from stored FX series for pairs no instrument of the run prices.
	Series func(from, to string) (float64, bool)
}

type fxSource struct {
	symbol  string
	sid     int32
	inverse bool
}

func (f *ledgerFX) Bind(symbols *ormCatalog.Catalog, prices *marketstate.PriceState, fixed map[string]float64) {
	f.symbols, f.prices, f.fixed, f.pairs = symbols, prices, fixed, nil
}

// Rate implements ledger.FXRates.
func (f *ledgerFX) Rate(from, to string) (dnum.Dec, bool) {
	if from == to {
		return dnum.NewFromInt(1), true
	}
	r, ok := f.rate(from, to)
	if !ok {
		return dnum.Zero, false
	}
	return dnum.NewFromFloat(r), true
}

func (f *ledgerFX) rate(from, to string) (float64, bool) {
	if from == to {
		return 1, true
	}
	if f == nil {
		return 0, false
	}
	if r, ok := refdata.FixedRate(f.fixed, from, to); ok {
		return r, true
	}
	f.priced = true
	key := from + "/" + to
	src, cached := f.pairs[key]
	if !cached || src.symbol == "" {
		if src = f.find(from, to); src.symbol != "" || !cached {
			if f.pairs == nil {
				f.pairs = map[string]fxSource{}
			}
			f.pairs[key] = src
		}
	}
	if src.symbol != "" && f.prices != nil {
		if p := f.prices.GetLastBarPriceAt(src.sid); p > 0 && !math.IsInf(p, 0) {
			if src.inverse {
				return 1 / p, true
			}
			return p, true
		}
	}
	if f.Series != nil {
		if r, ok := f.Series(from, to); ok && r > 0 && !math.IsInf(r, 0) {
			return r, true
		}
	}
	return 0, false
}

// find looks for an instrument of the catalog that has a price and quotes from in to, or to in from. Among
// several the fully paid one wins, then the direct quote, then the lowest sid, so the choice does not
// depend on map order.
func (f *ledgerFX) find(from, to string) fxSource {
	if f.symbols == nil || f.prices == nil {
		return fxSource{}
	}
	var best fxSource
	bestRank, bestSid := 0, int32(0)
	for sid, ins := range f.symbols.ListVenue("") {
		if ins == nil || ins.Kind == orm.KindOption {
			continue
		}
		direct := ins.Base == from && ins.Quote == to
		if !direct && !(ins.Base == to && ins.Quote == from) {
			continue
		}
		if !(f.prices.GetLastBarPriceAt(ins.ID) > 0) {
			continue
		}
		rank := 1
		if direct {
			rank++
		}
		if ins.Kind == orm.KindSpot {
			rank += 2
		}
		if rank > bestRank || (rank == bestRank && sid < bestSid) {
			best, bestRank, bestSid = fxSource{symbol: ins.Symbol, sid: ins.ID, inverse: !direct}, rank, sid
		}
	}
	return best
}

// ledgerFill is what the ledger booked for one fill of an order leg.
type LedgerFill struct {
	Qty      float64
	Price    float64
	Realized float64 // realised by the ledger on this fill, settlement currency
	Fee      float64 // total fee of the fill, in FeeCcy
	FeeCcy   string
	Items    ormo.FeeItems
	Legs     []ormo.LedgerLeg
	// Accrued is the cash of the accrued interest of a bond fill in the settlement currency: negative when the
	// fill paid it (a purchase), positive when it received it (a sale). It is attributed to the order like a
	// coupon, so that the order's profit nets the interest bought with the position against the coupon.
	Accrued float64
}

func ruleSide(buy bool) rule.Side {
	if buy {
		return rule.Buy
	}
	return rule.Sell
}

func execSide(buy bool) ledger.OrderSide {
	if buy {
		return ledger.Buy
	}
	return ledger.Sell
}

func Reject(li *LedgerInst, why rule.Reason) *ledger.OrderRejection {
	return &ledger.OrderRejection{Instrument: li.Id, Code: why.String(), Rule: why}
}

// QtyFromCost converts a stake expressed in the account's base currency into an order quantity. The stake is
// the notional value of the position (its margin is notional / leverage on margined instruments): it is
// converted to the instrument's settlement currency by the FX provider and sized by rule.QtyFromCost
// (multiplier, inverse valuation, lot, minimum quantity and notional).
func (l *AccountLedger) QtyFromCost(li *LedgerInst, buy bool, costBase, price, leverage float64) (float64, *ledger.OrderRejection) {
	rate, ok := l.Rate(l.base, li.Settle)
	if !ok {
		return 0, &ledger.OrderRejection{Instrument: li.Id, Code: RejectFXUnavailable}
	}
	qty, why := SizeFromCost(l.RulesAt(li, l.ClockMS), ruleSide(buy), costBase, rate, price, leverage)
	if why != rule.OK {
		return 0, Reject(li, why)
	}
	return qty, nil
}

// sizeFromCost is the sizing rule shared by the order manager and the strategy pre-check: costBase (the notional
// stake in the base currency) is converted with rate (base -> settlement currency), turned into the collateral
// the rules need for that notional, and sized by rule.QtyFromCost.
func SizeFromCost(rules *rule.RuleSet, side rule.Side, costBase, rate, price, leverage float64) (float64, rule.Reason) {
	unit := rules.Notional(price, 1)
	if !(unit > 0) || !(costBase > 0) {
		return 0, rule.BadInput
	}
	// the collateral of that notional under the instrument's margin rules
	collateral := costBase * rate * rules.InitMargin(side, price, 1, leverage) / unit
	return rules.QtyFromCost(side, collateral, price, leverage)
}

// entryNeed is what an opening order of qty at price commits, in the settlement currency: the full value of a
// fully paid instrument or the initial margin, plus the fee when it is charged in that currency.
func (l *AccountLedger) entryNeed(li *LedgerInst, buy bool, qty, price, leverage float64, maker bool) float64 {
	side := ruleSide(buy)
	rs := l.RulesAt(li, l.ClockMS)
	need := rs.InitMargin(side, price, qty, leverage)
	if fee := rs.Fee(rule.Fill{Side: side, Price: price, Qty: qty, Maker: maker}, nil); fee.Currency == li.Settle || fee.Currency == "" {
		need += math.Max(fee.Total, 0)
	}
	return need
}

// markObs is a close observed at the end of a bar.
type markObs struct {
	atMS  int64
	close float64
}

const markHistLen = 4

// markAsOf is the last close observed at or before asOfMS.
func (li *LedgerInst) markAsOf(asOfMS int64) (float64, bool) {
	for i := len(li.marks) - 1; i >= 0; i-- {
		if li.marks[i].atMS <= asOfMS {
			return li.marks[i].close, true
		}
	}
	return 0, false
}

// markCorrection is the change of the free funds (base currency) when every held cross-margined position is valued at
// the close known at asOfMS instead of the latest one. In a simulated bar the instruments are processed one after
// the other: an instrument already processed carries the close of the bar's end, which a fill earlier in the bar
// cannot know.
func (l *AccountLedger) markCorrection(asOfMS int64) float64 {
	if l.maxObsMS <= asOfMS {
		return 0
	}
	total := 0.0
	for _, li := range l.Order {
		if li.Cash || li.Isolated || len(li.marks) == 0 || li.marks[len(li.marks)-1].atMS <= asOfMS {
			continue
		}
		posLong, posShort := l.book.Sides(li.Id)
		if posLong.Total() == 0 && posShort.Total() == 0 {
			continue
		}
		old, ok := li.markAsOf(asOfMS)
		cur := l.markOf(li)
		if !(cur > 0) || ok && old == cur {
			continue
		}
		if !ok {
			// opened inside this bar: before its first close the position is worth its cost
			if li.Rules.Inverse() {
				continue
			}
			old = -1
		}
		rate, known := l.Rate(li.Settle, l.base)
		if !known {
			continue
		}
		m1, u1, _ := positionExposure(li, posLong, posShort, cur)
		var m0, u0 float64
		if old < 0 {
			m0 = positionMarginAtCost(li, posLong, posShort, cur)
		} else {
			m0, u0, _ = positionExposure(li, posLong, posShort, old)
		}
		total += ((u0 - u1) - (m0 - m1)) * rate
	}
	return total
}

// fundRelease is the free funds an exit booked at atMS added to the account.
type fundRelease struct {
	atMS int64
	base float64
	ccy  string // "" = free funds in the base currency; else the buying power of that settlement currency
}

// releaseKeepMS is how long a booked release stays relevant: entries are checked inside the bar being matched.
const releaseKeepMS = 2 * 86400 * 1000

// NoteRelease records the free funds (base currency) an exit filled at atMS added to the account. A simulated
// matching pass books the fills of one bar symbol by symbol: an exit that fills later in the bar than another
// symbol's entry is booked before that entry is checked, yet its funds did not exist at the entry's time.
func (l *AccountLedger) NoteRelease(atMS int64, base float64) { l.noteRelease(atMS, base, "") }

// NoteCashRelease is NoteRelease for a fully paid instrument: amount is the buying power its exit added to the
// cash of the settlement currency ccy.
func (l *AccountLedger) NoteCashRelease(atMS int64, amount float64, ccy string) {
	l.noteRelease(atMS, amount, ccy)
}

// CashPower is the buying power of the settlement currency of a fully paid instrument.
func (l *AccountLedger) CashPower(li *LedgerInst) float64 {
	return l.book.Cash(li.Settle).BuyingPower(li.Rules.Settlement().CashReuse).InexactFloat64()
}

func (l *AccountLedger) noteRelease(atMS int64, base float64, ccy string) {
	if !(base > 0) || atMS <= 0 {
		return
	}
	l.releases = append(l.releases, fundRelease{atMS, base, ccy})
	l.maxReleaseMS = max(l.maxReleaseMS, atMS)
	if len(l.releases) > 64 && len(l.releases)&63 == 0 {
		kept := l.releases[:0]
		for _, r := range l.releases {
			if r.atMS >= l.maxReleaseMS-releaseKeepMS {
				kept = append(kept, r)
			}
		}
		l.releases = kept
	}
}

// SetEntryAsOf sets the time the next CheckEntry is made as of (a simulated fill time); 0 clears it. The funds
// released by exits booked at a later time are then not available.
func (l *AccountLedger) SetEntryAsOf(ms int64) { l.entryAsOfMS = ms }

// releasedAfter is the sum of the releases booked for a time after asOfMS.
func (l *AccountLedger) releasedAfter(asOfMS int64, ccy string) float64 {
	sum := 0.0
	for _, r := range l.releases {
		if r.atMS > asOfMS && r.ccy == ccy {
			sum += r.base
		}
	}
	return sum
}

// EntryCheck is the outcome of CheckEntry.
type EntryCheck struct {
	Steps int64
	Qty   float64
	// Reduced tells that the funds covered only part of the wanted quantity (min_open_rate).
	Reduced bool
	// Need and Funds are what the wanted quantity commits and what the account had, in Currency.
	Need, Funds float64
	Currency    string
}

// NetBook is the filled quantity of the open round trips on an instrument, seen from a new entry: in its own
// direction and against it. A netting instrument holds only their difference, but every round trip is closed
// on its own later.
type NetBook struct{ Same, Opposite float64 }

// NetBookOf is the NetBook of an entry of sid (short when it sells) over the given open orders.
func NetBookOf(orders []*ormo.InOutOrder, sid int64, short bool) NetBook {
	var book NetBook
	for _, od := range orders {
		if od == nil || od.Sid != sid || od.Status >= ormo.InOutStatusFullExit || od.Enter == nil || !(od.Enter.Filled > 0) {
			continue
		}
		if od.Short == short {
			book.Same += od.Enter.Filled
		} else {
			book.Opposite += od.Enter.Filled
		}
	}
	return book
}

// CheckEntryRules validates an opening order against the instrument's rules only, not the account's funds.
func (l *AccountLedger) CheckEntryRules(li *LedgerInst, buy bool, qty, price, leverage float64, status string) error {
	req := l.entryRequest(li, buy, qty, price, leverage, status)
	_, err := l.book.CheckOrder(req)
	return err
}

func (l *AccountLedger) entryRequest(li *LedgerInst, buy bool, qty, price, leverage float64, status string) ledger.OrderRequest {
	req := ledger.OrderRequest{Instrument: li.Id, Side: execSide(buy), Qty: qty, RefPrice: price, Status: status, Leverage: leverage, AtMS: l.ClockMS}
	if li.bond != nil {
		_, req.AccruedPerUnit = l.accruedOf(li, 1, l.ClockMS)
	}
	if li.under != nil {
		req.UnderlyingPrice = l.underlyingPrice(li)
	}
	return req
}

// CheckEntry validates an opening order of qty at price against the rules (status, short selling, lot and
// minimum quantity, minimum notional: Book.CheckOrder) and against the account's funds: the settled cash of
// the settlement currency for a fully paid instrument, the free margin (FreeFunds) for a margined one.
// When the funds cover more than minRate of the order the quantity is reduced to what they cover; otherwise
// the order is rejected with insufficient_funds. Every refusal is an *ledger.OrderRejection.
//
// On a netting instrument with open round trips against the order (book.Opposite): the part of the order that
// keeps its own direction no larger than the opposite one (Opposite-Same) only reduces what the account can end
// up holding, so it needs no funds and is never cut or refused for them. The rest must be payable together with
// the round trips already open in the order's direction, with the margin of the netted position counted as
// funds: the account then stays covered whichever round trips are closed later.
func (l *AccountLedger) CheckEntry(li *LedgerInst, buy bool, qty, price, leverage, minRate float64, maker bool, status string, open ...NetBook) (EntryCheck, error) {
	var book NetBook
	if len(open) > 0 {
		book = open[0]
	}
	req := l.entryRequest(li, buy, qty, price, leverage, status)
	plan, err := l.book.CheckOrder(req)
	if err != nil {
		return EntryCheck{}, err
	}
	out := EntryCheck{Steps: plan.Steps, Qty: plan.Qty, Currency: li.Settle}
	if li.Cash {
		out.Funds = l.book.Cash(li.Settle).BuyingPower(li.Rules.Settlement().CashReuse).InexactFloat64()
		if l.entryAsOfMS > 0 && len(l.releases) > 0 {
			out.Funds -= l.releasedAfter(l.entryAsOfMS, li.Settle)
		}
	} else {
		free, ok := l.FreeFunds()
		rate, known := l.Rate(l.base, li.Settle)
		if !ok || !known {
			return out, &ledger.OrderRejection{Instrument: li.Id, Code: RejectValueUnavailable}
		}
		if l.entryAsOfMS > 0 {
			free += l.markCorrection(l.entryAsOfMS)
			if len(l.releases) > 0 {
				free -= l.releasedAfter(l.entryAsOfMS, "")
			}
		}
		out.Funds = free * rate
	}
	// stacked is what the order's own direction already holds, reducing the part of the order that needs no funds
	stacked, reducing := 0.0, 0.0
	if !li.Cash && li.nets() && book.Opposite > li.Step/2 {
		stacked, reducing = book.Same, math.Max(book.Opposite-book.Same, 0)
		out.Funds += l.netMargin(li)
	}
	need := func(q float64) float64 {
		if reducing > 0 && q <= reducing+li.Step/2 {
			return 0
		}
		return l.entryNeed(li, buy, stacked+q, price, leverage, maker)
	}
	covers := func(n float64) bool { return n == 0 || n <= out.Funds*(1+1e-12) }
	out.Need = need(plan.Qty)
	if covers(out.Need) {
		return out, nil
	}
	// open what the funds cover, on the instrument's quantity grid
	want := (stacked+plan.Qty)*out.Funds/out.Need - stacked
	if reducing > 0 {
		want = math.Max(want, reducing)
	} else if !(want > 0) || want/plan.Qty <= minRate {
		return out, &ledger.OrderRejection{Instrument: li.Id, Code: ledger.RejectInsufficientFunds}
	}
	for i := 0; i < 6 && want > 0; i++ {
		req.Qty = want
		plan, err = l.book.CheckOrder(req)
		if err != nil {
			break
		}
		if covers(need(plan.Qty)) {
			out.Steps, out.Qty, out.Reduced = plan.Steps, plan.Qty, true
			return out, nil
		}
		want = math.Max(plan.Qty-math.Max(li.Step, plan.Qty*1e-6), reducing)
	}
	return out, &ledger.OrderRejection{Instrument: li.Id, Code: ledger.RejectInsufficientFunds}
}

// netMargin is what the netted position of an instrument holds back from the free funds, in the settlement
// currency: its initial margin, less the open result of an isolated position that FreeFunds leaves out. Valued
// at the same mark as the free funds of the check.
func (l *AccountLedger) netMargin(li *LedgerInst) float64 {
	posLong, posShort := l.book.Sides(li.Id)
	if posLong.Total() == 0 && posShort.Total() == 0 {
		return 0
	}
	mark := l.markOf(li)
	if l.entryAsOfMS > 0 && !li.Isolated {
		if old, ok := li.markAsOf(l.entryAsOfMS); ok {
			mark = old
		}
	}
	if !(mark > 0) {
		return 0
	}
	margin, unrealized, _ := positionExposure(li, posLong, posShort, mark)
	if li.Isolated {
		margin += unrealized
	}
	return math.Max(margin, 0)
}

func feeItemsOf(f ledger.FeeBreakdown) ormo.FeeItems {
	return ormo.FeeItems{Currency: f.Currency, Commission: f.Commission.InexactFloat64(), Tax: f.Tax.InexactFloat64(),
		Transfer: f.Transfer.InexactFloat64(), Exchange: f.Exchange.InexactFloat64(), Other: f.Other.InexactFloat64()}
}

// applyTrade books one fill and adds the result to out.
func (l *AccountLedger) applyTrade(out *LedgerFill, li *LedgerInst, orderID string, buy bool, offset rule.Offset, steps int64, price float64, maker bool, atMS int64, enter bool) error {
	return l.bookTrade(out, li, ledger.Trade{OrderID: orderID, Side: execSide(buy), Offset: offset, Steps: steps, Maker: maker, AtMS: atMS}, price, enter)
}

func (l *AccountLedger) bookTrade(out *LedgerFill, li *LedgerInst, trade ledger.Trade, price float64, enter bool) error {
	l.tradeSeq++
	trade.ID, trade.Instrument = "t"+strconv.FormatUint(l.tradeSeq, 10), li.Id
	trade.Price, trade.AtMS = dnum.NewFromFloat(price), max(trade.AtMS, 0)
	steps, atMS := trade.Steps, trade.AtMS
	if li.bond != nil {
		trade.Accrued, _ = l.accruedOf(li, steps, atMS)
	}
	res, err := l.book.ApplyTrade(trade)
	if err != nil {
		return err
	}
	l.Ver++
	l.emitter.ObserveFill(li.Id, price)
	if acc := trade.Accrued.InexactFloat64(); acc != 0 {
		if trade.Side == ledger.Buy {
			acc = -acc
		}
		out.Accrued += acc
	}
	out.Qty += li.Inst.Quantity(steps)
	out.Price = price
	out.Realized += res.Realized.InexactFloat64()
	out.Fee += res.Fee.Total.InexactFloat64()
	out.FeeCcy = res.Fee.Currency
	out.Items = out.Items.Add(feeItemsOf(res.Fee))
	for k := 0; k < res.N; k++ {
		leg := res.Legs[k]
		out.Legs = append(out.Legs, ormo.LedgerLeg{Enter: enter, Offset: leg.Offset.String(), Qty: li.Inst.Quantity(leg.Steps), Price: price, AtMS: atMS})
	}
	if len(out.Legs) > 0 && res.N > 0 {
		out.Legs[len(out.Legs)-1].Fee = res.Fee.Total.InexactFloat64()
	}
	return nil
}

// FillEntry books the fill of an opening order. orderID keys the working order, so that a per-order minimum
// fee is charged once across its partial fills.
func (l *AccountLedger) FillEntry(li *LedgerInst, orderID string, buy bool, steps int64, price, leverage float64, maker bool, atMS int64) (LedgerFill, error) {
	offset := rule.OffsetNone
	if li.Inst.UsesOffsets() || li.Inst.Hedged() {
		offset = rule.OffsetOpen
	}
	var out LedgerFill
	err := l.applyTrade(&out, li, orderID, buy, offset, steps, price, maker, atMS, true)
	if err == nil {
		li.leverage = leverage
	}
	return out, err
}

// Nets is nets for the order managers.
func (li *LedgerInst) Nets() bool { return li.nets() }

// nets reports whether the instrument keeps one net position that an order of either direction may reduce
// or reverse (a one-way market that allows short positions).
func (li *LedgerInst) nets() bool {
	return !li.Inst.UsesOffsets() && !li.Inst.Hedged() && li.Inst.ShortAllowed()
}

// CheckExit validates a reduction of qty (buy closes a short position): status, the sellable quantity
// (T+N locks), lot rounding and the split into close-today / close-yesterday legs. On a netting instrument
// the order's own direction may already have been netted away by other orders of the account, so only the
// status is checked there.
func (l *AccountLedger) CheckExit(li *LedgerInst, buy bool, qty float64, status string) error {
	if li.nets() {
		if why := rule.StatusReason(status, false); why != rule.OK {
			return Reject(li, why)
		}
		return nil
	}
	_, err := l.book.CheckOrder(ledger.OrderRequest{Instrument: li.Id, Side: execSide(buy), Reduce: true, Qty: l.closable(li, buy, qty), Status: status, AtMS: l.ClockMS})
	return err
}

// closable clamps qty to the position it reduces when the difference is rounding noise of a restated order
// (a split leaves fractions of a quantity step).
func (l *AccountLedger) closable(li *LedgerInst, buy bool, qty float64) float64 {
	pos := l.book.Position(li.Id)
	side := pos.Long
	if buy {
		side = pos.Short
	}
	if total := li.Inst.Quantity(side.Total()); qty > total && qty-total < li.Step {
		return total
	}
	return qty
}

// FillExit books the fill of a reduction of qty at price: one trade per close leg the rules require
// (close-today before close-yesterday where the venue distinguishes them). On a netting instrument the fill
// reduces the opposite side and opens the rest.
func (l *AccountLedger) FillExit(li *LedgerInst, orderID string, buy bool, qty, price float64, maker bool, atMS int64, status string) (LedgerFill, error) {
	var out LedgerFill
	if li.nets() {
		steps := int64(math.Floor(qty/li.Step + 1e-6))
		if steps <= 0 {
			return out, Reject(li, rule.BelowLot)
		}
		return out, l.applyTrade(&out, li, orderID, buy, rule.OffsetNone, steps, price, maker, atMS, false)
	}
	plan, err := l.book.CheckOrder(ledger.OrderRequest{Instrument: li.Id, Side: execSide(buy), Reduce: true, Qty: l.closable(li, buy, qty), Status: status, AtMS: l.ClockMS})
	if err != nil {
		return out, err
	}
	for k := 0; k < plan.N; k++ {
		leg := plan.Legs[k]
		if err := l.applyTrade(&out, li, orderID, buy, leg.Send, leg.Steps, price, maker, atMS, false); err != nil {
			return out, err
		}
	}
	return out, nil
}

// BookFact books a fill as a fact, the way a venue report is booked: T+N sell locks are not enforced and a
// close leg takes what the position has. It serves the final close of a run (positions the rules would not
// let go today are still closed) and the replay of recorded orders, whose recorded fee is then authoritative
// (fee nil = charged by the rule set).
func (l *AccountLedger) BookFact(li *LedgerInst, orderID string, buy, enter bool, qty, price float64, maker bool, fee *ledger.FeeBreakdown, atMS int64) (LedgerFill, error) {
	var out LedgerFill
	steps := int64(math.Floor(l.closableOr(li, buy, qty, enter)/li.Step + 1e-6))
	if steps <= 0 {
		return out, Reject(li, rule.BelowLot)
	}
	offset := rule.OffsetNone
	if li.Inst.UsesOffsets() || li.Inst.Hedged() {
		offset = rule.OffsetClose
		if enter {
			offset = rule.OffsetOpen
		}
	}
	err := l.bookTrade(&out, li, ledger.Trade{OrderID: orderID, Side: execSide(buy), Offset: offset, Steps: steps, Maker: maker,
		AtMS: atMS, Fee: fee, Venue: true}, price, enter)
	return out, err
}

func (l *AccountLedger) closableOr(li *LedgerInst, buy bool, qty float64, enter bool) float64 {
	if enter || li.nets() {
		return qty
	}
	return l.closable(li, buy, qty)
}

// CloseOrder ends a working order of the ledger (its fee state is final).
func (l *AccountLedger) CloseOrder(orderID string) {
	_ = l.book.CloseOrder(orderID)
}

// Exposure is the position of an instrument as strategies may use it: total and sellable quantity per side
// (sellable excludes T+N locks and quantity reserved by working orders) and the today / yesterday split.
type Exposure struct {
	Long, Short                   float64
	LongSellable, ShortSellable   float64
	LongToday, ShortToday         float64
	LongYesterday, ShortYesterday float64
}

// Exposure reads the ledger position of a catalog instrument (zero when the ledger never traded it).
func (l *AccountLedger) Exposure(sid int32) Exposure {
	li := l.Insts[sid]
	if li == nil {
		return Exposure{}
	}
	pos := l.book.Position(li.Id)
	q := li.Inst.Quantity
	return Exposure{Long: q(pos.Long.Total()), Short: q(pos.Short.Total()),
		LongSellable: q(pos.Long.Sellable()), ShortSellable: q(pos.Short.Sellable()),
		LongToday: q(pos.Long.Today), ShortToday: q(pos.Short.Today),
		LongYesterday: q(pos.Long.Yesterday), ShortYesterday: q(pos.Short.Yesterday)}
}

// ObserveBar feeds a finished bar of a registered instrument: its raw close is the instrument's mark and the
// settlement price of its trading day (the bar's settle column, else the day's last close).
func (l *AccountLedger) ObserveBar(li *LedgerInst, endMS int64, close, settle float64) {
	l.emitter.ObservePrice(li.Id, endMS, close)
	if close > 0 {
		if len(li.marks) == markHistLen {
			copy(li.marks, li.marks[1:])
			li.marks = li.marks[:markHistLen-1]
		}
		li.marks = append(li.marks, markObs{endMS, close})
		l.maxObsMS = max(l.maxObsMS, endMS)
	}
	if settle > 0 {
		l.emitter.ObserveSettle(li.Id, endMS, settle)
	}
	if close > 0 {
		li.fallback = false
	}
	l.book.MarkMoved(li.Id)
	// A mark only changes the account value of a held instrument (or an FX source, see ObserveFXSource): a
	// flat instrument keeps the cached value.
	if l.valPriced || l.freePriced || l.book.Holds(li.Id) {
		l.Ver++
	}
}

// ObserveFXSource notes a bar of an instrument the account never traded. Its price matters only when the last
// valuation converted a currency through a price source.
func (l *AccountLedger) ObserveFXSource() {
	if l.valPriced || l.freePriced {
		l.Ver++
	}
}

// ObserveFunding schedules a funding settlement of a perpetual (longs pay a positive rate). A settlement
// time is scheduled once.
func (l *AccountLedger) ObserveFunding(li *LedgerInst, atMS int64, rate float64) {
	if _, dup := li.funded[atMS]; dup || atMS <= 0 {
		return
	}
	if li.funded == nil {
		li.funded = map[int64]struct{}{}
	}
	li.funded[atMS] = struct{}{}
	l.emitter.ObserveFunding(li.Id, atMS, rate, 0)
}

// SettleFundingTo applies the scheduled funding settlements of an instrument due at or before atMS, ahead of
// the settlement clock (Advance). A fill dated inside a bar calls it first, so that the position is charged
// the settlements it was held through and an opening fill is not charged the ones before it.
func (l *AccountLedger) SettleFundingTo(li *LedgerInst, atMS int64) error {
	if li == nil || len(li.funded) == 0 || atMS <= 0 {
		return nil
	}
	return l.emitter.AdvanceFunding(li.Id, atMS, l.applyEvent)
}

// ObserveAdjEvent turns an ex-date event of the data layer (orm.AdjEvent) into ledger events at its ex time,
// see CorpActionsOf.
func (l *AccountLedger) ObserveAdjEvent(evt *orm.AdjEvent) {
	if evt == nil || evt.Kind != orm.AdjEventCorpAction {
		return
	}
	li := l.Insts[evt.Sid]
	if li == nil {
		return
	}
	for _, a := range CorpActionsOf(li.Id, evt, l.emitter.LastPrice(li.Id)) {
		l.emitter.AddCorpAction(a)
	}
}

// CorpActionsOf is the one translation of an ex-date event of the data layer into ledger corporate actions of
// instrument id, shared by the simulated ledger (back-test) and the embedded execution account (live, dry-run):
// the corporate actions the event carries (corp_action rows), or, when only a vendor factor is known, the split
// and cash dividend the factor implies (cash per old unit = last close x (1 - PriceRatio x ShareRatio)).
func CorpActionsOf(id string, evt *orm.AdjEvent, lastClose float64) []ledger.CorpAction {
	if evt == nil || evt.Kind != orm.AdjEventCorpAction {
		return nil
	}
	var out []ledger.CorpAction
	if len(evt.Actions) > 0 {
		for _, a := range evt.Actions {
			if a != nil {
				out = append(out, ledger.CorpAction{Instrument: id, ExMS: a.ExMS, Type: a.Type, Ratio: a.Ratio, Cash: a.Cash,
					Currency: a.Currency, PayMS: a.PayMS})
			}
		}
		return out
	}
	share := evt.ShareRatio
	if !(share > 0) {
		share = 1
	}
	if lastClose > 0 && evt.PriceRatio > 0 {
		if cash := lastClose * (1 - evt.PriceRatio*share); cash > lastClose*1e-9 {
			out = append(out, ledger.CorpAction{Instrument: id, ExMS: evt.TimeMS, Type: ledger.CorpDividend, Cash: cash})
		}
	}
	if share != 1 {
		out = append(out, ledger.CorpAction{Instrument: id, ExMS: evt.TimeMS, Type: ledger.CorpSplit, Ratio: share})
	}
	return out
}

// Due reports whether a settlement event is due at nowMS (a cheap check for the per-bar path).
func (l *AccountLedger) Due(nowMS int64) bool {
	if nowMS > l.ClockMS {
		l.ClockMS = nowMS
		if l.bonds > 0 {
			// accrued interest moves with time: the cached account value is stale on every step
			l.book.SetValuationTime(nowMS)
			l.Ver++
		}
	}
	next := l.emitter.NextMS()
	return next != 0 && next <= nowMS
}

// Advance applies every settlement event due at or before nowMS to the book, in time order: trading-day
// rolls, daily marks, funding, swap, corporate actions, expiry. Events the instrument's rules do not have
// are ignored; an unsupported one (physical delivery) is reported once and skipped.
func (l *AccountLedger) Advance(nowMS int64) error {
	if !l.Due(nowMS) {
		return nil
	}
	return l.emitter.Advance(nowMS, l.applyEvent)
}

func (l *AccountLedger) applyEvent(ev ledger.BookEvent) error {
	res, err := l.book.Apply(ev)
	if err != nil {
		if errors.Is(err, ledger.ErrNotApplicable) {
			return nil
		}
		if errors.Is(err, ledger.ErrUnsupported) {
			l.warnOnce("unsupported:"+string(ev.Kind)+":"+ev.Instrument, "settlement event is not supported and was skipped", "kind", string(ev.Kind),
				"instrument", l.symbolOf(ev.Instrument), "err", err.Error())
			return nil
		}
		return fmt.Errorf("%s %s at %d: %w", ev.Kind, l.symbolOf(ev.Instrument), ev.AtMS, err)
	}
	l.Ver++
	if l.OnEvent != nil && res.Applied {
		l.OnEvent(ev, res)
	}
	return nil
}

// ApplyCash books an explicit cash amount of an instrument (positive credits the account) as a funding
// settlement: the approximate funding of a back-test without funding data.
func (l *AccountLedger) ApplyCash(li *LedgerInst, kind ledger.EventKind, amount float64, atMS int64) error {
	if amount == 0 {
		return nil
	}
	l.deposits++
	_, err := l.book.Apply(ledger.BookEvent{ID: "cash:" + strconv.Itoa(l.deposits), Kind: kind, AtMS: max(atMS, 0), Instrument: li.Id,
		Amount: dnum.NewFromFloat(amount).Round(li.Inst.MoneyScale)})
	l.Ver++
	if errors.Is(err, ledger.ErrNotApplicable) {
		return nil
	}
	return err
}

// LiquidationDue reports whether the account's equity no longer covers the maintenance margin of its
// margined positions (AccountValue.LiquidationDue). Accounts holding only fully paid instruments are never
// liquidated. An unavailable value is not a decision: ok is false and the caller must not liquidate.
//
// Isolated positions are not part of this test: each is judged alone (IsolatedDue) and the account is judged on
// the cash and the cross positions that remain once their reserved margins and results are set aside.
func (l *AccountLedger) LiquidationDue() (due bool, value ledger.AccountValue, ok bool) {
	if l.margined == 0 {
		return false, ledger.AccountValue{}, true
	}
	v, err := l.Value()
	if err != nil || !v.Available {
		return false, v, false
	}
	if l.Isolated == 0 {
		due, err = v.LiquidationDue()
		return due, v, err == nil
	}
	pool, maint, ok := l.crossPool(v)
	if !ok {
		return false, v, false
	}
	due = maint > 0 && pool < maint
	v.Equity, v.MaintMargin = dnum.NewFromFloat(pool), dnum.NewFromFloat(maint)
	return due, v, true
}

// AdverseMark is the price of the bar that is worst for the position of li: the low for a net long, the high for a
// net short (0 when the instrument is flat or the bar has no such price).
func (l *AccountLedger) AdverseMark(li *LedgerInst, high, low float64) float64 {
	posLong, posShort := l.book.Sides(li.Id)
	long, short := posLong.Total(), posShort.Total()
	switch {
	case long == 0 && short == 0:
		return 0
	case long >= short:
		return low
	}
	return high
}

// LiquidationDueIntrabar is the liquidation test (cross, and the isolated positions) with the positions valued at
// the given adverse prices instead of their last closes: marks maps an instrument to the worst price of the bar
// being processed, so that all positions of the same bar time count at their worst at once. The ledger's marks and
// cached values are restored on return, so nothing else sees the adverse prices. due lists the isolated
// instruments whose own margin no longer covers their maintenance requirement at those prices.
func (l *AccountLedger) LiquidationDueIntrabar(marks map[*LedgerInst]float64) (due bool, value ledger.AccountValue, ok bool, isolated []*LedgerInst) {
	lastGood := l.lastGood
	for li, p := range marks {
		li.advMark = p
		l.book.MarkMoved(li.Id)
	}
	l.Ver++
	defer func() {
		for li := range marks {
			li.advMark = 0
			l.book.MarkMoved(li.Id)
		}
		l.lastGood = lastGood
		l.Ver++
	}()
	isolated = l.IsolatedDue()
	due, value, ok = l.LiquidationDue()
	return
}

// crossPool is the equity and the maintenance margin of the cross part of an account that also holds isolated
// positions: the equity less what the isolated positions reserve and have gained or lost, and the maintenance
// margin of the cross positions alone.
func (l *AccountLedger) crossPool(v ledger.AccountValue) (pool, maint float64, ok bool) {
	pool, maint = v.Equity.InexactFloat64(), v.MaintMargin.InexactFloat64()
	rated, crossOpen := true, false
	valued := l.exposure(func(li *LedgerInst, margin, unrealized, _ float64) {
		if !li.Isolated {
			crossOpen = crossOpen || !li.Cash
			return
		}
		rate, known := l.Rate(li.Settle, l.base)
		if !known {
			rated = false
			return
		}
		pool -= (margin + unrealized) * rate
		maint -= l.maintOf(li) * rate
	})
	if !crossOpen {
		maint = 0 // nothing is margined across the account: no account-wide requirement (not a rounding residue)
	}
	return pool, maint, valued && rated
}

// maintOf is the maintenance margin of the instrument's open positions at the current mark, in its settlement
// currency.
func (l *AccountLedger) maintOf(li *LedgerInst) float64 {
	mark := l.markOf(li)
	if !(mark > 0) {
		return 0
	}
	posLong, posShort := l.book.Sides(li.Id)
	var total float64
	for k, steps := range [2]int64{posLong.Total(), posShort.Total()} {
		if steps == 0 {
			continue
		}
		side := rule.Buy
		if k == 1 {
			side = rule.Sell
		}
		total += li.Rules.MaintMargin(side, mark, li.Inst.Quantity(steps))
	}
	return total
}

// reservedMargin is the margin an isolated position of qty (cost basis cost, in the settlement currency)
// reserved: the initial margin at its average entry price and the leverage it was opened with.
func (li *LedgerInst) reservedMargin(side rule.Side, cost, qty float64) float64 {
	unit := li.Rules.Notional(1, qty)
	if !(unit > 0) || !(cost > 0) {
		return 0
	}
	price := cost / unit
	if li.Rules.Inverse() {
		price = unit / cost
	}
	return li.Rules.InitMargin(side, price, qty, li.leverage)
}

// IsolatedDue lists the isolated instruments with an open position whose own margin no longer covers its
// maintenance requirement: reserved margin + unrealised result < maintenance margin at the mark. Positions that
// cannot be valued (no mark or rate) are skipped.
func (l *AccountLedger) IsolatedDue() []*LedgerInst {
	if l.Isolated == 0 {
		return nil
	}
	var due []*LedgerInst
	l.exposure(func(li *LedgerInst, margin, unrealized, _ float64) {
		if li.Isolated && margin+unrealized < l.maintOf(li) {
			due = append(due, li)
		}
	})
	return due
}

// isolatedReserved is the margin the position of li on one side reserved and its quantity, in the settlement
// currency.
func (l *AccountLedger) IsolatedReserved(li *LedgerInst, short bool) (margin float64, qty float64) {
	posLong, posShort := l.book.Sides(li.Id)
	sp, side := posLong, rule.Buy
	if short {
		sp, side = posShort, rule.Sell
	}
	steps := sp.Total()
	if steps == 0 {
		return 0, 0
	}
	qty = li.Inst.Quantity(steps)
	return li.reservedMargin(side, sp.Cost.InexactFloat64(), qty), qty
}

// CapLoss credits back what an isolated position lost beyond its margin: the account never loses more than the
// position reserved. realized is the result the closing fill booked (negative = loss), share the part of the
// position's reserved margin the fill closed. It returns the credited amount (0 when the loss is within the
// margin).
func (l *AccountLedger) CapLoss(li *LedgerInst, realized, share float64, atMS int64) (float64, error) {
	excess := -realized - share
	if !li.Isolated || !(excess > share*1e-9+1e-12) {
		return 0, nil
	}
	if err := l.Deposit(li.Settle, excess, atMS); err != nil {
		return 0, err
	}
	return excess, nil
}

// ReplayFill books one leg of a recorded order into the simulated account as a fact: its recorded quantity,
// average price and fee, and on the exit leg the funding and income the order recorded. Reports use it to
// rebuild an account's equity from an order list.
func (w *VenueBalances) ReplayFill(od *ormo.InOutOrder, enter bool) error {
	l, err := w.EnsureLedger()
	if err != nil {
		return err
	}
	li, err := l.Instrument(int32(od.Sid))
	if err != nil {
		return err
	}
	sub, buy := od.Enter, !od.Short
	if !enter {
		sub, buy = od.Exit, od.Short
	}
	if sub == nil || !(sub.Filled > 0) || !(sub.Average > 0) {
		return nil
	}
	feeCcy := sub.FeeType
	if feeCcy == "" {
		feeCcy = li.Settle
	}
	total := dnum.NewFromFloat(sub.Fee)
	fee := &ledger.FeeBreakdown{Currency: feeCcy, Total: total, Commission: total}
	if enter {
		li.leverage = od.Leverage
	}
	if _, err = l.BookFact(li, "", buy, enter, sub.Filled, sub.Average, false, fee, sub.UpdateAt); err != nil {
		return err
	}
	if !enter {
		if ol := od.Ledger(); ol != nil {
			if err = l.ApplyCash(li, ledger.EventFunding, ol.Funding+ol.Income, sub.UpdateAt); err != nil {
				return err
			}
		}
	}
	return nil
}

// ObserveMark gives the simulated ledger the mark of an instrument (a raw price) outside the order
// manager's bar feed (report replay).
func (w *VenueBalances) ObserveMark(sid int32, atMS int64, price float64) {
	if w == nil || w.ledger == nil {
		return
	}
	if li := w.ledger.Insts[sid]; li != nil && price > 0 {
		w.ledger.emitter.ObservePrice(li.Id, atMS, price)
		li.fallback = false
		w.ledger.book.MarkMoved(li.Id)
	}
	w.ledger.Ver++
}

// LiquidationDue reports whether the simulated account's equity no longer covers the maintenance margin of
// its margined positions. valued is false when the account cannot be valued now (no decision is made).
func (w *VenueBalances) LiquidationDue() (due, valued bool) {
	if w == nil || w.ledger == nil {
		return false, true
	}
	due, _, valued = w.ledger.LiquidationDue()
	return due, valued
}
