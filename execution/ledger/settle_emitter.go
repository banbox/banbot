package ledger

import (
	"container/heap"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
)

// SettleEmitter turns time, market data and reference data into the ledger events a Book (or a Store) needs
// besides trades: trading-day rolls per calendar, daily mark-to-market of futures, perpetual funding,
// overnight swap, corporate actions (dividend at the ex-date and its payment, split, rights issue), expiry
// and delisting cash-out, bond coupons. Back-test, dry-run and live use this one component: the host feeds
// it what it observed (bars, funding points, swap rates, corporate actions), advances it with the clock and
// applies the events it returns to its ledger (Book.Apply or Store.ApplyBookEvent).
//
// The emitter holds no ledger state. Event identities are deterministic ("roll:<calendar>:<day>",
// "mtm:<instrument>:<day>", "fund:<instrument>:<ms>", ...), so re-emitting after a restart is absorbed by the
// ledger's idempotency; SetRolled seeds the last rolled day so that a restart does not roll a day again.
//
// It is not safe for concurrent use: drive it from the account's serial section.
type SettleEmitter struct {
	Insts map[string]*settleInst `json:"-"`
	Cals  map[string]*settleCal  `json:"-"`
	calID []string               // sorted, for a deterministic order
	queue settleQueue
	seq   uint64
	// Holdings, when set, tells whether the account holds the instrument (long and short quantity in steps).
	// Position-dependent events (mark, funding, swap, dividend, coupon, split, rights) of a flat instrument
	// are then skipped instead of emitted as no-ops, and a rights issue is subscribed in full.
	Holdings func(instrument string) (long, short int64)
	// Skipped receives every event that could not be emitted (no price to settle at).
	Skipped func(kind EventKind, instrument string, atMS int64, reason string)
	// Fixing supplies the price of an instrument at atMS when the emitter did not observe it (the underlying
	// of an expiring option that is not traded): the last close at or before atMS. nil: only observed prices.
	Fixing func(instrument string, atMS int64) (price float64, ok bool)
}

// SettleInstrument is what the emitter needs of an instrument.
type SettleInstrument struct {
	ID string // the ledger identity (Instrument.ID)
	// CalendarID must equal Instrument.Calendar: the ledger ages positions by that name. Calendar is the
	// calendar itself; nil is the always-open calendar.
	CalendarID string
	Calendar   *calendar.Calendar
	Rules      *rule.RuleSet
	ExpiryMS   int64 // last trading time of a dated contract, 0 = none
	DelistMS   int64 // delisting time, 0 = none
	// Bond schedules the coupons and the redemption of a bond; Option describes an option's payoff, so that its
	// expiry is settled at the underlying's price (the underlying must be tracked to be observed, or Fixing
	// must supply it).
	Bond   *BondTerms
	Option *EuropeanOption
}

type settleInst struct {
	SettleInstrument
	settle    rule.Settlement
	close     float64 // last observed close
	closeMS   int64
	fill      float64 // price of the first fill before any close was observed: the funding mark until then
	daySettle float64 // settlement price observed for settleDay
	settleDay int32
	swapLong  float64
	swapShort float64
	terminal  bool
}

type settleCal struct {
	id      string
	cal     *calendar.Calendar
	loc     *time.Location
	Day     int32 `json:"-"` // current trading day (rolled)
	dayEnd  int64 // end of the last session of day
	marked  bool  // day was marked to market
	nextDay int32 // next trading day, 0 = unknown (outside the calendar's range)
	nextMS  int64 // when nextDay begins
	started bool
	from    int64 // when the emitter began to follow this calendar (first Advance, or the start of the last rolled day)
	insts   []*settleInst
}

type settleItem struct {
	ev  BookEvent
	seq uint64
}

type settleQueue []settleItem

func (q settleQueue) Len() int { return len(q) }

func (q settleQueue) Less(i, j int) bool {
	if q[i].ev.AtMS != q[j].ev.AtMS {
		return q[i].ev.AtMS < q[j].ev.AtMS
	}
	return q[i].seq < q[j].seq
}

func (q settleQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }

func (q *settleQueue) Push(x any) { *q = append(*q, x.(settleItem)) }

func (q *settleQueue) Pop() any {
	old := *q
	n := len(old)
	it := old[n-1]
	*q = old[:n-1]
	return it
}

// NewSettleEmitter creates an empty emitter.
func NewSettleEmitter() *SettleEmitter {
	return &SettleEmitter{Insts: map[string]*settleInst{}, Cals: map[string]*settleCal{}}
}

// Track registers an instrument (idempotent; a later call replaces the descriptor and keeps observations).
// A dated contract's expiry and a delisting time are scheduled.
func (e *SettleEmitter) Track(inst SettleInstrument) {
	if inst.ID == "" {
		return
	}
	if inst.Calendar == nil {
		inst.Calendar = calendar.FullDay
	}
	si, ok := e.Insts[inst.ID]
	if !ok {
		si = &settleInst{}
		e.Insts[inst.ID] = si
	}
	oldCal, oldExpiry, oldDelist := si.CalendarID, si.ExpiryMS, si.DelistMS
	si.SettleInstrument = inst
	if inst.Rules != nil {
		si.settle = inst.Rules.Settlement()
	}
	if !ok || oldCal != inst.CalendarID {
		if ok {
			if c := e.Cals[oldCal]; c != nil {
				for i, x := range c.insts {
					if x == si {
						c.insts = append(c.insts[:i], c.insts[i+1:]...)
						break
					}
				}
			}
		}
		c := e.Cals[inst.CalendarID]
		if c == nil {
			loc, err := time.LoadLocation(inst.Calendar.Zone())
			if err != nil || loc == nil {
				loc = time.UTC
			}
			c = &settleCal{id: inst.CalendarID, cal: inst.Calendar, loc: loc}
			e.Cals[inst.CalendarID] = c
			e.calID = append(e.calID, inst.CalendarID)
			sort.Strings(e.calID)
		}
		c.insts = append(c.insts, si)
	}
	if inst.ExpiryMS > 0 && (!ok || oldExpiry != inst.ExpiryMS) {
		kind, id := EventExpiry, "expiry:"
		if o := inst.Option; o != nil && o.Physical() {
			// delivery is not carried out by default: the position is closed at its last price, or exercised
			// into the underlying when the rule set asks for it
			kind, id = EventExpiryClose, "expclose:"
			if inst.Rules != nil && inst.Rules.Settlement().ExercisePolicy == "exercise" {
				kind, id = EventExercise, "exercise:"
			}
		}
		e.Schedule(BookEvent{ID: id + inst.ID, Kind: kind, AtMS: inst.ExpiryMS, Instrument: inst.ID})
	}
	if b := inst.Bond; b != nil && !ok {
		e.scheduleBond(inst.ID, b, si.settle.CouponRecordDays)
	}
	if inst.DelistMS > 0 && (!ok || oldDelist != inst.DelistMS) {
		e.Schedule(BookEvent{ID: "delist:" + inst.ID, Kind: EventDelist, AtMS: inst.DelistMS, Instrument: inst.ID})
	}
}

// SetDelist sets the delisting time of a registered instrument and schedules its delist event (see Track).
func (e *SettleEmitter) SetDelist(id string, delistMS int64) {
	if si := e.Insts[id]; si != nil {
		inst := si.SettleInstrument
		inst.DelistMS = delistMS
		e.Track(inst)
	}
}

// Tracked reports whether the instrument is registered.
func (e *SettleEmitter) Tracked(id string) bool { _, ok := e.Insts[id]; return ok }

// SetRolled seeds the last trading day the ledger already rolled for a calendar (Book.TradingDay), so that a
// restarted host continues after it.
func (e *SettleEmitter) SetRolled(calendarID string, day int32) {
	if c := e.Cals[calendarID]; c != nil && day > c.Day {
		c.Day, c.started, c.marked = day, true, true
		c.from = c.Midnight(day)
		c.dayEnd = e.endOfDay(c, day)
		e.findNext(c)
	}
}

// SetRolledAt is SetRolled for a restart at nowMS: a day still in progress keeps its end-of-day mark to market
// pending (the previous process may not have emitted it; identities absorb a repeat), a day that ended is not
// marked again.
func (e *SettleEmitter) SetRolledAt(calendarID string, day int32, nowMS int64) {
	e.SetRolled(calendarID, day)
	if c := e.Cals[calendarID]; c != nil && c.Day == day && c.dayEnd > nowMS {
		c.marked = false
	}
}

// ObserveBar records the close and, when the row carries one, the settlement price of a finished bar.
// values is the bar's DataSeries.Values row; endMS its end.
func (e *SettleEmitter) ObserveBar(id string, endMS int64, values map[string]any) {
	si := e.Insts[id]
	if si == nil || endMS < si.closeMS {
		return
	}
	if c := valueFloat(values["close"]); c > 0 {
		si.close, si.closeMS = c, endMS
	}
	if s := valueFloat(values["settle"]); s > 0 {
		if day, ok := si.Calendar.TradingDay(endMS - 1); ok {
			si.daySettle, si.settleDay = s, day
		}
	}
}

// ObserveFill records the price of a fill. It is the funding mark of an instrument that has no observed close
// yet (its first position opened in the bar that registered it), and is otherwise ignored: it is not a close
// (LastPrice and valuation do not see it).
func (e *SettleEmitter) ObserveFill(id string, price float64) {
	if si := e.Insts[id]; si != nil && price > 0 && si.close <= 0 && si.fill <= 0 {
		si.fill = price
	}
}

// ObservePrice records a last price without a bar (a live mark or ticker).
func (e *SettleEmitter) ObservePrice(id string, atMS int64, price float64) {
	if si := e.Insts[id]; si != nil && price > 0 && atMS >= si.closeMS {
		si.close, si.closeMS = price, atMS
	}
}

// ObserveSettle records the settlement price of the trading day that contains the bar ending at endMS, for
// callers that feed prices without the bar's value row (ObservePrice).
func (e *SettleEmitter) ObserveSettle(id string, endMS int64, settle float64) {
	if si := e.Insts[id]; si != nil && settle > 0 {
		if day, ok := si.Calendar.TradingDay(endMS - 1); ok {
			si.daySettle, si.settleDay = settle, day
		}
	}
}

// CloseRef is the cell LastPrice reads for a tracked instrument (nil when the id is not tracked). It stays valid
// while the instrument is tracked, so a per-bar reader can skip the id lookup.
func (e *SettleEmitter) CloseRef(id string) *float64 {
	if si := e.Insts[id]; si != nil {
		return &si.close
	}
	return nil
}

// LastPrice is the last observed close of an instrument, 0 when none.
func (e *SettleEmitter) LastPrice(id string) float64 {
	if si := e.Insts[id]; si != nil {
		return si.close
	}
	return 0
}

// FundingEventID is the identity of the funding settlement of an instrument at atMS: every source of the same
// settlement (the backtest emitter, the paper funding feed) uses it, so a settlement is booked once.
func FundingEventID(id string, atMS int64) string {
	return "fund:" + id + ":" + strconv.FormatInt(atMS, 10)
}

// ObserveFunding schedules a perpetual funding settlement at atMS with rate (longs pay a positive rate).
// mark is the mark price of the settlement; 0 uses the last observed close when the event is emitted.
func (e *SettleEmitter) ObserveFunding(id string, atMS int64, rate, mark float64) {
	si := e.Insts[id]
	if si == nil || atMS <= 0 || rate == 0 || si.Rules != nil && !si.settle.Funding {
		return
	}
	ev := BookEvent{ID: FundingEventID(id, atMS), Kind: EventFunding, AtMS: atMS, Instrument: id,
		Rate: dnum.NewFromFloat(rate)}
	if mark > 0 {
		ev.Price = dnum.NewFromFloat(mark)
	}
	e.Schedule(ev)
}

// SetSwap sets the overnight financing of an instrument per quantity unit and night, for long and short
// positions (positive credits the account). It is charged at every trading-day roll of the instrument's
// calendar until changed; zero for both turns it off.
func (e *SettleEmitter) SetSwap(id string, perUnitLong, perUnitShort float64) {
	if si := e.Insts[id]; si != nil {
		si.swapLong, si.swapShort = perUnitLong, perUnitShort
	}
}

// CorpAction is a corporate action in ledger terms (the data layer's corp_action row).
type CorpAction struct {
	Instrument string
	ExMS       int64
	Type       string  // CorpDividend, CorpSplit, CorpRights
	Ratio      float64 // split: new units per old unit; rights: entitlement per unit held
	Cash       float64 // dividend: cash per unit; rights: subscription price
	Currency   string  // dividend currency, "" = the settlement currency
	PayMS      int64   // dividend pay time, 0 or <= ExMS = paid at the ex time
	TaxRate    float64 // withholding tax on the dividend, 0 = none
}

// Corporate action types of CorpAction.Type (the names of the data layer).
const (
	CorpDividend = "dividend"
	CorpSplit    = "split"
	CorpRights   = "rights"
)

// CorpEventSource supplies corporate actions with an ex time in (afterMS, untilMS]. A host without a push
// feed of ex-date events implements it over its corp_action store and calls LoadCorpActions.
type CorpEventSource interface {
	CorpActions(instrument string, afterMS, untilMS int64) ([]CorpAction, error)
}

// LoadCorpActions schedules the corporate actions of every tracked instrument from a source.
func (e *SettleEmitter) LoadCorpActions(src CorpEventSource, afterMS, untilMS int64) error {
	ids := make([]string, 0, len(e.Insts))
	for id := range e.Insts {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		actions, err := src.CorpActions(id, afterMS, untilMS)
		if err != nil {
			return err
		}
		for _, a := range actions {
			a.Instrument = id
			e.AddCorpAction(a)
		}
	}
	return nil
}

// AddCorpAction schedules one corporate action at its ex time: a dividend becomes a Dividend event and a
// DividendPay at the pay time, a split a Split event (fractions cashed at the last close before the ex
// time), a rights issue a Rights event. Identities derive from instrument, type and ex time, so feeding the
// same action twice is harmless.
func (e *SettleEmitter) AddCorpAction(a CorpAction) {
	if a.Instrument == "" || a.ExMS <= 0 {
		return
	}
	at := strconv.FormatInt(a.ExMS, 10)
	switch a.Type {
	case CorpDividend:
		if !(a.Cash > 0) {
			return
		}
		id := "div:" + a.Instrument + ":" + at
		payMS := max(a.PayMS, a.ExMS)
		declared := BookEvent{ID: id, Kind: EventDividend, AtMS: a.ExMS, Instrument: a.Instrument, Currency: a.Currency,
			PerUnit: dnum.NewFromFloat(a.Cash), TaxRate: dnum.NewFromFloat(a.TaxRate)}
		if payMS > a.ExMS {
			// the receivable keeps its pay time: a restarted host schedules the payment from the ledger
			declared.PayAtMS = payMS
		}
		e.Schedule(declared)
		e.Schedule(BookEvent{ID: "divpay:" + a.Instrument + ":" + at, Kind: EventDividendPay, AtMS: payMS, Instrument: a.Instrument, Ref: id})
	case CorpSplit:
		if !(a.Ratio > 0) || a.Ratio == 1 {
			return
		}
		e.Schedule(BookEvent{ID: "split:" + a.Instrument + ":" + at, Kind: EventSplit, AtMS: a.ExMS, Instrument: a.Instrument,
			Ratio: dnum.NewFromFloat(a.Ratio)})
	case CorpRights:
		if !(a.Ratio > 0) || !(a.Cash > 0) {
			return
		}
		e.Schedule(BookEvent{ID: "rights:" + a.Instrument + ":" + at, Kind: EventRights, AtMS: a.ExMS, Instrument: a.Instrument,
			Ratio: dnum.NewFromFloat(a.Ratio), Price: dnum.NewFromFloat(a.Cash)})
	}
}

// AddCoupon schedules a bond interest payment of perUnit per quantity unit.
func (e *SettleEmitter) AddCoupon(id string, atMS int64, perUnit float64, currency string) {
	if id == "" || atMS <= 0 || !(perUnit > 0) {
		return
	}
	e.Schedule(BookEvent{ID: "coupon:" + id + ":" + strconv.FormatInt(atMS, 10), Kind: EventCoupon, AtMS: atMS, Instrument: id,
		Currency: currency, PerUnit: dnum.NewFromFloat(perUnit)})
}

// Schedule queues a ready ledger event for its AtMS. Events of one time keep their scheduling order.
func (e *SettleEmitter) Schedule(ev BookEvent) {
	if ev.ID == "" || ev.AtMS <= 0 {
		return
	}
	e.seq++
	heap.Push(&e.queue, settleItem{ev: ev, seq: e.seq})
}

// midnight is the local midnight that begins date in the calendar's time zone.
func (c *settleCal) Midnight(date int32) int64 {
	y, m, d := int(date/10000), int(date/100%100), int(date%100)
	return time.Date(y, time.Month(m), d, 0, 0, 0, 0, c.loc).UnixMilli()
}

func (e *SettleEmitter) endOfDay(c *settleCal, date int32) int64 {
	if c.cal.Is24x7() {
		return c.Midnight(date) + 24*3600*1000
	}
	if day, ok := c.cal.Day(date); ok && len(day.Sessions) > 0 {
		return day.Sessions[len(day.Sessions)-1].End
	}
	return 0
}

// startOfDay is when the trading day begins: its first session or its local midnight, whichever is earlier.
func (e *SettleEmitter) startOfDay(c *settleCal, date int32) int64 {
	start := c.Midnight(date)
	if c.cal.Is24x7() {
		return start
	}
	if day, ok := c.cal.Day(date); ok && len(day.Sessions) > 0 && day.Sessions[0].Start < start {
		start = day.Sessions[0].Start
	}
	return start
}

func nextDate(date int32) int32 {
	t := time.Date(int(date/10000), time.Month(date/100%100), int(date%100)+1, 0, 0, 0, 0, time.UTC)
	return int32(t.Year()*10000 + int(t.Month())*100 + t.Day())
}

// findNext locates the trading day after c.day.
func (e *SettleEmitter) findNext(c *settleCal) {
	c.nextDay, c.nextMS = 0, 0
	if c.cal.Is24x7() {
		c.nextDay = nextDate(c.Day)
		c.nextMS = c.Midnight(c.nextDay)
		return
	}
	// the day list is sparse over weekends and holidays: look a year ahead at most
	if days := c.cal.Days(c.Day+1, c.Day+10000); len(days) > 0 {
		c.nextDay = days[0].Date
		c.nextMS = e.startOfDay(c, c.nextDay)
	}
}

func (e *SettleEmitter) held(id string) bool {
	if e.Holdings == nil {
		return true
	}
	long, short := e.Holdings(id)
	return long != 0 || short != 0
}

func (e *SettleEmitter) skip(kind EventKind, id string, atMS int64, reason string) {
	if e.Skipped != nil {
		e.Skipped(kind, id, atMS, reason)
	}
}

// markDay emits the daily mark-to-market of calendar c's instruments for c.day.
func (e *SettleEmitter) markDay(c *settleCal, emit func(BookEvent) error) error {
	c.marked = true
	if c.Day == 0 {
		return nil
	}
	for _, si := range c.insts {
		if !si.settle.DailyMark || si.terminal || !e.held(si.ID) {
			continue
		}
		price := si.close
		if si.settleDay == c.Day && si.daySettle > 0 {
			price = si.daySettle
		}
		if !(price > 0) {
			e.skip(EventMarkToMarket, si.ID, c.dayEnd, "no settlement price or close")
			continue
		}
		ev := BookEvent{ID: fmt.Sprintf("mtm:%s:%d", si.ID, c.Day), Kind: EventMarkToMarket, AtMS: c.dayEnd, Instrument: si.ID,
			Price: dnum.NewFromFloat(price)}
		if err := emit(ev); err != nil {
			return err
		}
	}
	return nil
}

func (e *SettleEmitter) rollDay(c *settleCal, emit func(BookEvent) error) error {
	day, at := c.nextDay, c.nextMS
	if !c.marked {
		if err := e.markDay(c, emit); err != nil {
			return err
		}
	}
	// overnight financing of the day that ends, before positions age
	if c.Day != 0 {
		for _, si := range c.insts {
			if !si.settle.Swap || si.terminal || si.swapLong == 0 && si.swapShort == 0 || !e.held(si.ID) {
				continue
			}
			ev := BookEvent{ID: fmt.Sprintf("swap:%s:%d", si.ID, day), Kind: EventSwap, AtMS: at, Instrument: si.ID,
				PerUnit: dnum.NewFromFloat(si.swapLong), PerUnitShort: dnum.NewFromFloat(si.swapShort)}
			if err := emit(ev); err != nil {
				return err
			}
		}
	}
	if err := emit(BookEvent{ID: fmt.Sprintf("roll:%s:%d", c.id, day), Kind: EventRollDay, AtMS: at, Calendar: c.id, TradingDay: day}); err != nil {
		return err
	}
	c.Day, c.marked, c.started = day, false, true
	c.dayEnd = e.endOfDay(c, day)
	e.findNext(c)
	return nil
}

// start establishes the calendar's current trading day at the first Advance.
func (e *SettleEmitter) start(c *settleCal, nowMS int64, emit func(BookEvent) error) error {
	c.started = true
	if c.from == 0 {
		c.from = nowMS
	}
	day, ok := c.cal.TradingDay(nowMS)
	if !ok {
		// between trading days: the next roll establishes the day
		if c.cal.Is24x7() {
			return nil
		}
		from := localDate(nowMS, c.loc)
		if days := c.cal.Days(from, from+10000); len(days) > 0 {
			c.nextDay, c.nextMS = days[0].Date, e.startOfDay(c, days[0].Date)
			if c.nextMS <= nowMS { // the day already began by its midnight rule
				return e.rollDay(c, emit)
			}
		}
		return nil
	}
	c.nextDay, c.nextMS = day, min(nowMS, e.startOfDay(c, day))
	return e.rollDay(c, emit)
}

func localDate(ms int64, loc *time.Location) int32 {
	t := time.UnixMilli(ms).In(loc)
	return int32(t.Year()*10000 + int(t.Month())*100 + t.Day())
}

// NextMS is the time of the earliest event the emitter knows it will have to emit (a day boundary or a
// scheduled event), 0 when none. A host uses it to skip Advance while nothing is due.
func (e *SettleEmitter) NextMS() int64 {
	next := int64(0)
	take := func(ms int64) {
		if ms > 0 && (next == 0 || ms < next) {
			next = ms
		}
	}
	if len(e.queue) > 0 {
		take(e.queue[0].ev.AtMS)
	}
	for _, c := range e.Cals {
		if !c.started {
			return 1
		}
		if !c.marked {
			take(c.dayEnd)
		}
		take(c.nextMS)
	}
	return next
}

// Advance emits, in time order, every event due at or before nowMS. emit applies an event to the ledger; an
// error stops the advance and is returned (the event stays due and is emitted again by the next Advance —
// identities make that safe). ErrNotApplicable from the ledger (the instrument's rules do not have that
// settlement) is the caller's to ignore.
func (e *SettleEmitter) Advance(nowMS int64, emit func(BookEvent) error) error {
	for _, id := range e.calID {
		if c := e.Cals[id]; !c.started {
			if err := e.start(c, nowMS, emit); err != nil {
				return err
			}
		}
	}
	for {
		// the earliest due item among day ends, day rolls and scheduled events
		var cal *settleCal
		kind, at := 0, int64(0)
		for _, id := range e.calID {
			c := e.Cals[id]
			if !c.marked && c.dayEnd > 0 && c.dayEnd <= nowMS && (kind == 0 || c.dayEnd < at) {
				cal, kind, at = c, 1, c.dayEnd
			}
			if c.nextMS > 0 && c.nextMS <= nowMS && (kind == 0 || c.nextMS < at) {
				cal, kind, at = c, 2, c.nextMS
			}
		}
		if len(e.queue) > 0 && e.queue[0].ev.AtMS <= nowMS && (kind == 0 || e.queue[0].ev.AtMS < at) {
			kind = 3
		}
		switch kind {
		case 0:
			return nil
		case 1:
			if err := e.markDay(cal, emit); err != nil {
				cal.marked = false
				return err
			}
		case 2:
			if err := e.rollDay(cal, emit); err != nil {
				return err
			}
		case 3:
			item := e.queue[0]
			if err := e.emitScheduled(item.ev, emit); err != nil {
				return err
			}
			heap.Pop(&e.queue)
		}
	}
}

// AdvanceFunding emits, in time order, the scheduled funding settlements of one instrument due at or before
// nowMS and leaves every other event queued. A host whose fills are dated inside a bar calls it before it
// books a fill at nowMS: the settlements the position was held through are charged to the position as it was
// before the fill, and the ones before an opening fill find no position. Advance alone settles at the times a
// host advances to (the bar starts), which misses the settlements between the last advance and the fill.
func (e *SettleEmitter) AdvanceFunding(id string, nowMS int64, emit func(BookEvent) error) error {
	if len(e.queue) == 0 || e.queue[0].ev.AtMS > nowMS {
		return nil
	}
	var kept []settleItem
	var err error
	for len(e.queue) > 0 && e.queue[0].ev.AtMS <= nowMS {
		item := heap.Pop(&e.queue).(settleItem)
		if err == nil && item.ev.Kind == EventFunding && item.ev.Instrument == id {
			if err = e.emitScheduled(item.ev, emit); err == nil {
				continue
			}
		}
		kept = append(kept, item)
	}
	for _, item := range kept {
		heap.Push(&e.queue, item)
	}
	return err
}

// emitScheduled completes a scheduled event with the prices it needs and emits it.
func (e *SettleEmitter) emitScheduled(ev BookEvent, emit func(BookEvent) error) error {
	si := e.Insts[ev.Instrument]
	switch ev.Kind {
	case EventDividendPay, EventCouponPay:
		// applies to the receivable of its Dividend event, whatever the position is now; a dividend that
		// declared nothing for the account has nothing to pay
		if err := emit(ev); err != nil && !errors.Is(err, ErrNoReceivable) {
			return err
		}
		return nil
	case EventDeposit, EventWithdraw, EventConvert, EventRollDay, EventVenuePosition:
		return emit(ev)
	}
	if !e.scheduledDue(si, ev) {
		return nil
	}
	if si != nil && si.Option != nil && (ev.Kind == EventExpiry || ev.Kind == EventExercise || ev.Kind == EventExpiryClose) {
		return e.emitOptionEnd(si, ev, emit)
	}
	ev, priced := e.priceScheduled(si, ev)
	if !priced {
		return nil
	}
	if err := emit(ev); err != nil {
		return err
	}
	if si != nil && (ev.Kind == EventExpiry || ev.Kind == EventDelist) {
		si.terminal = true
	}
	return nil
}

// scheduledDue reports whether a scheduled event still applies: its instrument is not terminal, a coupon is
// not from before the emitter began to follow the account, and the account holds the instrument (an expiry or
// delisting of an instrument not held still closes it).
func (e *SettleEmitter) scheduledDue(si *settleInst, ev BookEvent) bool {
	if si != nil && si.terminal {
		return false
	}
	if ev.Kind == EventCoupon && si != nil {
		// a coupon due before the emitter began to follow the account was not the account's: the lots held now
		// did not exist at its record date (a bond issued years ago schedules its whole history)
		if c := e.Cals[si.CalendarID]; c != nil && c.from > 0 && ev.AtMS < c.from {
			return false
		}
	}
	if !e.held(ev.Instrument) {
		if ev.Kind == EventExpiry || ev.Kind == EventDelist {
			if si != nil {
				si.terminal = true
			}
		}
		return false
	}
	return true
}

// priceScheduled fills the price (or share count) a scheduled event needs from the prices the emitter has
// observed. It reports false, after recording the skip, when the event cannot be priced.
func (e *SettleEmitter) priceScheduled(si *settleInst, ev BookEvent) (BookEvent, bool) {
	last := 0.0
	if si != nil {
		last = si.close
	}
	switch ev.Kind {
	case EventFunding:
		if ev.Amount.IsZero() && !ev.Price.IsPositive() {
			if !(last > 0) && si != nil {
				last = si.fill
			}
			if !(last > 0) {
				e.skip(ev.Kind, ev.Instrument, ev.AtMS, "no mark price")
				return ev, false
			}
			ev.Price = dnum.NewFromFloat(last)
		}
	case EventSplit:
		if !ev.Price.IsPositive() && last > 0 {
			// fractions are cashed at the last close before the ex time, restated to the new share count
			ev.Price = dnum.NewFromFloat(last).Div(ev.Ratio)
		}
	case EventRights:
		if ev.Steps == 0 && e.Holdings != nil {
			long, _ := e.Holdings(ev.Instrument)
			ev.Steps = dnum.NewFromInt(long).Mul(ev.Ratio).Floor().IntPart()
		}
	case EventExpiry, EventDelist:
		if !ev.Price.IsPositive() {
			price := last
			if si != nil && si.daySettle > 0 && ev.Kind == EventExpiry {
				price = si.daySettle
			}
			if !(price > 0) && ev.Kind == EventExpiry {
				e.skip(ev.Kind, ev.Instrument, ev.AtMS, "no final settlement price")
				return ev, false
			}
			if price > 0 {
				ev.Price = dnum.NewFromFloat(price)
			}
		}
	}
	return ev, true
}

// scheduleBond queues the coupons and the redemption of a bond. With recordDays > 0 a coupon is declared that
// many calendar days before its pay date (the record or ex-date) and paid on the pay date. The final coupon
// precedes the redemption at the maturity date.
func (e *SettleEmitter) scheduleBond(id string, b *BondTerms, recordDays int) {
	coupons, err := b.Coupons(0, b.MaturityAtMS())
	if err != nil {
		e.skip(EventCoupon, id, 0, "bond terms: "+err.Error())
		return
	}
	for _, c := range coupons {
		at := strconv.FormatInt(c.AtMS, 10)
		ev := BookEvent{ID: "coupon:" + id + ":" + at, Kind: EventCoupon, AtMS: c.AtMS, Instrument: id, PerUnit: dnum.NewFromFloat(c.PerUnit)}
		if recordDays > 0 {
			ev.AtMS, ev.PayAtMS = c.AtMS-int64(recordDays)*24*3600*1000, c.AtMS
			e.Schedule(ev)
			e.Schedule(BookEvent{ID: "couponpay:" + id + ":" + at, Kind: EventCouponPay, AtMS: c.AtMS, Instrument: id, Ref: ev.ID})
			continue
		}
		e.Schedule(ev)
	}
	e.Schedule(BookEvent{ID: "redeem:" + id, Kind: EventRedeem, AtMS: b.MaturityAtMS(), Instrument: id, Price: dnum.NewFromInt(100)})
}

// fixingOf is the price of an instrument the emitter observed, else the Fixing hook's.
func (e *SettleEmitter) fixingOf(id string, atMS int64) (float64, bool) {
	if si := e.Insts[id]; si != nil {
		if si.close > 0 && si.closeMS <= atMS {
			return si.close, true
		}
	}
	if e.Fixing != nil {
		if p, ok := e.Fixing(id, atMS); ok && p > 0 {
			return p, true
		}
	}
	return 0, false
}

// emitOptionEnd settles the end of an option's life with the underlying's price at its expiry:
//
//   - Expiry (cash or unknown delivery): cash at the intrinsic value of that price;
//   - Exercise (physical delivery, policy exercise): into the underlying position; when the account cannot
//     carry it out (ErrExerciseNotPossible) the position is closed at the intrinsic value instead, and the skip
//     is reported;
//   - ExpiryClose (physical delivery, policy auto_close): cashed out at the option's last observed price, else
//     at its intrinsic value.
//
// An event whose price is not known is skipped (reported) and the position stays open.
func (e *SettleEmitter) emitOptionEnd(si *settleInst, ev BookEvent, emit func(BookEvent) error) error {
	under, haveUnder := e.fixingOf(si.Option.UnderlyingID, ev.AtMS)
	intrinsic := dnum.Zero
	if haveUnder {
		intrinsic = si.Option.Payoff(dnum.NewFromFloat(under))
	}
	var err error
	switch ev.Kind {
	case EventExpiry, EventExercise:
		if !haveUnder {
			e.skip(ev.Kind, ev.Instrument, ev.AtMS, "no underlying price at the expiry")
			return nil
		}
		ev.Price = dnum.NewFromFloat(under)
		err = emit(ev)
		if ev.Kind == EventExercise && errors.Is(err, ErrExerciseNotPossible) {
			e.skip(ev.Kind, ev.Instrument, ev.AtMS, err.Error()+" (closed at the intrinsic value instead)")
			err = emit(BookEvent{ID: "expclose:" + ev.Instrument, Kind: EventExpiryClose, AtMS: ev.AtMS, Instrument: ev.Instrument, Price: intrinsic})
		}
	case EventExpiryClose:
		switch {
		case si.close > 0 && si.closeMS <= ev.AtMS:
			ev.Price = dnum.NewFromFloat(si.close)
		case haveUnder:
			ev.Price = intrinsic
		default:
			e.skip(ev.Kind, ev.Instrument, ev.AtMS, "no option price and no underlying price at the expiry")
			return nil
		}
		err = emit(ev)
	}
	if err == nil {
		si.terminal = true
	}
	return err
}
