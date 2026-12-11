package orm

import (
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/banbox/banbot/calendar"
)

// RollBar is one trading day of one contract; DayMS is the trading-day start (the 1d bar ts).
type RollBar struct {
	DayMS             int64
	Close, Volume, OI float64
}

// RollContract is a contract with its daily bars, ascending.
type RollContract struct {
	Ins  *Instrument
	Bars []RollBar
}

// RollSwitch is one change of the contract a continuous series trades.
type RollSwitch struct {
	DecisionMS int64 // trading day D whose data decided
	EffectMS   int64 // start of the next trading day D+1 of the calendar: its first session or its 1d bar label if earlier (the previous evening for night sessions)
	From, To   *Instrument
	FromClose  float64
	ToClose    float64
	Reason     string // RollReasonLead, RollReasonExpiry, RollReasonExpired, RollReasonInitial
}

// DeriveRolls derives the roll switches of the rank-th contract of a product from the daily bars of its contracts.
// It is pure and deterministic. The result is prefix stable: every decision uses only the data up to its own
// decision day, so deriving from data up to D gives exactly the switches of deriving from more data whose
// DecisionMS is <= D. Rules, with D the trading day being processed and "available" a contract that has a bar with
// a positive close on D and has not reached its expiry (expiry date <= D means the contract cannot be held on D+1):
//
//   - Order of contracts ("better"): open interest descending (when no contract has OI on D, volume only), then
//     volume descending, then later Expiry, then Symbol, then ID. This picks the initial holder and the best of
//     several qualified candidates.
//   - Lead (default): the first holder is the best available contract of the first day with data (reason
//     "initial", effective at the start of that very day, see startOf). The holder H is replaced by X when X leads H in
//     both volume and OI (strictly, OI only when OI exists on D) for LeadDays consecutive days D, with X available,
//     X not in the same-day exclusion set of better ranks, and X expiring later than H (when both expiries are known:
//     no roll back to an earlier expiry). The switch is effective at the start (startOf) of the next trading day.
//   - A holder with no usable bar on D (halted or gone) or with expiry date <= D is replaced by the best candidate
//     (reason "expired") immediately; when none exists the holder stays and the next day tries again. A halted
//     (not expired) holder is only replaced by a contract that expires later.
//   - ExpiryDays > 0: when the trading days after D up to and including the expiry date of the holder are
//     <= ExpiryDays, the holder is replaced by the best candidate that expires later and is itself outside that window
//     (reason "expiry"); lead candidates inside the window are not considered either. Contracts without Expiry are
//     never expiry-rolled and never in the window; the "expires later" guard only applies when both expiries are known.
//   - Rank k >= 2: ranks 1..k are simulated day by day. Rank r works on the available contracts without the holders
//     rank 1..r-1 have on the same day (after their own decision). When the rank-r holder is one of them it is
//     replaced at once by the best remaining contract (reason "lead", no streak, no expiry guard). Only the switches
//     of rank k are returned; a rank without a holder yet gets one (reason "initial", effective that day) as soon as a
//     contract is available.
//   - Kind calendar: per day the available contracts with a known expiry (outside the ExpiryDays window) sorted by
//     Expiry, Symbol, ID; the rank-th is the target. The holder is replaced by the target when the holder is
//     unavailable (reason "expired"), or the target expires later than the holder (reason "expiry"); the series never
//     moves to an earlier expiry unless the holder is unavailable.
//
// FromClose is the holder's close of D, or its last earlier close when it has no bar on D (0 when it never had one).
// Days that are not trading days of cal are ignored. When the calendar knows no trading day after the decision day the
// derivation stops (later days cannot take effect either).
func DeriveRolls(cal *calendar.Calendar, contracts []RollContract, rule RollRule) ([]RollSwitch, error) {
	rule, err := rule.normalized()
	if err != nil {
		return nil, err
	}
	if rule.Kind == RollKindVenue {
		return nil, fmt.Errorf("roll kind %q has no local derivation: use SyncRollTableFromVenue", rule.Kind)
	}
	if cal == nil {
		cal = calendar.FullDay
	}
	rc := newRollCalendar(cal)

	cs := make([]*rollContract, 0, len(contracts))
	for _, c := range contracts {
		if c.Ins == nil {
			return nil, fmt.Errorf("derive rolls: a contract has no instrument")
		}
		cs = append(cs, newRollContract(rc, c))
	}
	sort.SliceStable(cs, func(i, j int) bool { return rollInsLess(cs[i].ins, cs[j].ins) })

	dayMS := make(map[int32]int64)
	for _, c := range cs {
		for date, b := range c.bars {
			if ms, ok := dayMS[date]; !ok || b.DayMS < ms {
				dayMS[date] = b.DayMS
			}
		}
	}
	dates := make([]int32, 0, len(dayMS))
	for date := range dayMS {
		dates = append(dates, date)
	}
	sort.Slice(dates, func(i, j int) bool { return dates[i] < dates[j] })

	eng := &rollEngine{rc: rc, rule: rule, cs: cs, held: make([]int, rule.Rank), streak: make([]map[int]int, rule.Rank)}
	for i := range eng.held {
		eng.held[i] = -1
	}
	for _, date := range dates {
		if stop := eng.day(date, dayMS[date]); stop {
			break
		}
	}
	return eng.out, nil
}

type rollContract struct {
	ins       *Instrument
	bars      map[int32]RollBar // by trading date; Close > 0 only, Volume and OI cleaned
	expDate   int32             // trading date of the expiry, 0 = unknown
	lastClose float64
}

func rollClean(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0
	}
	return v
}

func newRollContract(rc *rollCalendar, c RollContract) *rollContract {
	out := &rollContract{ins: c.Ins, bars: make(map[int32]RollBar, len(c.Bars))}
	if c.Ins.Expiry > 0 {
		out.expDate = rc.expDate(c.Ins.Expiry)
	}
	for _, b := range c.Bars {
		if !(b.Close > 0) || math.IsInf(b.Close, 0) {
			continue
		}
		date, ok := rc.dateOf(b.DayMS)
		if !ok {
			continue
		}
		b.Volume, b.OI = rollClean(b.Volume), rollClean(b.OI)
		if old, dup := out.bars[date]; dup && old.DayMS <= b.DayMS {
			continue
		}
		out.bars[date] = b
	}
	return out
}

// rollCalendar answers the trading-day questions of the derivation.
type rollCalendar struct {
	cal *calendar.Calendar
	loc *time.Location
}

func newRollCalendar(cal *calendar.Calendar) *rollCalendar {
	loc, err := time.LoadLocation(cal.Zone())
	if err != nil || cal.Is24x7() {
		loc = time.UTC
	}
	return &rollCalendar{cal: cal, loc: loc}
}

func (rc *rollCalendar) dateOf(ms int64) (int32, bool) {
	if date, ok := rc.cal.TradingDay(ms); ok {
		return date, true
	}
	if label, ok := rc.cal.DayLabel(ms); ok {
		return rc.cal.TradingDay(label)
	}
	return 0, false
}

func rollDateOf(t time.Time) int32 {
	return int32(t.Year()*10000 + int(t.Month())*100 + t.Day())
}

func (rc *rollCalendar) expDate(expiryMS int64) int32 {
	return rollDateOf(time.UnixMilli(expiryMS).In(rc.loc))
}

func rollEpochDay(date int32) int64 {
	t := time.Date(int(date/10000), time.Month(date/100%100), int(date%100), 0, 0, 0, 0, time.UTC)
	return t.Unix() / 86400
}

// daysTo counts the trading days in (from, to].
func (rc *rollCalendar) daysTo(from, to int32) int {
	if to <= from {
		return 0
	}
	if rc.cal.Is24x7() {
		return int(rollEpochDay(to) - rollEpochDay(from))
	}
	return len(rc.cal.Days(from+1, to))
}

// startOf returns when a point of the trading day date takes effect: its first session start, or the day's 1d bar
// label (the local midnight), whichever is earlier. A night session starts the evening before (earlier than the label,
// so the intraday bars of that evening belong to the new contract); on a day-only calendar the label comes first, so
// the daily bar of the day, labelled with the midnight, is read from the new contract as well (a segment starting at
// the first session would leave that bar to the previous contract).
func (rc *rollCalendar) startOf(date int32, first int64) int64 {
	label := time.Date(int(date/10000), time.Month(date/100%100), int(date%100), 0, 0, 0, 0, rc.loc).UnixMilli()
	return min(first, label)
}

// openOf returns the first bar-forming session start of a listed trading day.
func (rc *rollCalendar) openOf(day calendar.Day) (int64, bool) {
	if len(day.Sessions) == 0 {
		return 0, false
	}
	first := day.Sessions[0].Start
	if open, ok := rc.cal.NextOpen(first - 1); ok && open >= first && open < day.Sessions[len(day.Sessions)-1].End {
		first = open
	}
	return rc.startOf(day.Date, first), true
}

// firstOpen is the effect time of a point on the trading day date, see startOf.
func (rc *rollCalendar) firstOpen(date int32) (int64, bool) {
	if rc.cal.Is24x7() {
		return rollEpochDay(date) * 86400000, true
	}
	day, ok := rc.cal.Day(date)
	if !ok {
		return 0, false
	}
	return rc.openOf(day)
}

// nextOpen is the effect time of a point on the trading day after date, which may be the previous evening.
func (rc *rollCalendar) nextOpen(date int32) (int64, bool) {
	if rc.cal.Is24x7() {
		return (rollEpochDay(date) + 1) * 86400000, true
	}
	days := rc.cal.Days(date+1, 99991231)
	if len(days) == 0 {
		return 0, false
	}
	return rc.openOf(days[0])
}

type rollEngine struct {
	rc     *rollCalendar
	rule   RollRule
	cs     []*rollContract
	held   []int         // per rank, index into cs, -1 none
	streak []map[int]int // per rank: candidate -> consecutive leading days
	out    []RollSwitch

	// the day being processed
	date   int32
	useOI  bool
	avail  []int // contracts with a bar today that can still be held tomorrow
	chosen []int
}

func (e *rollEngine) bar(i int) (RollBar, bool) {
	b, ok := e.cs[i].bars[e.date]
	return b, ok
}

func (e *rollEngine) expired(i int) bool {
	d := e.cs[i].expDate
	return d > 0 && d <= e.date
}

func (e *rollEngine) inWindow(i int) bool {
	d := e.cs[i].expDate
	return e.rule.ExpiryDays > 0 && d > 0 && e.rc.daysTo(e.date, d) <= e.rule.ExpiryDays
}

// later reports whether x may follow h: it expires later, or one of the expiries is unknown.
func (e *rollEngine) later(x, h int) bool {
	xe, he := e.cs[x].ins.Expiry, e.cs[h].ins.Expiry
	return xe <= 0 || he <= 0 || xe > he
}

// better is the order of contracts today, see DeriveRolls.
func (e *rollEngine) better(a, b int) bool {
	ba, _ := e.bar(a)
	bb, _ := e.bar(b)
	if e.useOI && ba.OI != bb.OI {
		return ba.OI > bb.OI
	}
	if ba.Volume != bb.Volume {
		return ba.Volume > bb.Volume
	}
	ia, ib := e.cs[a].ins, e.cs[b].ins
	if ia.Expiry != ib.Expiry {
		return ia.Expiry > ib.Expiry
	}
	if ia.Symbol != ib.Symbol {
		return ia.Symbol < ib.Symbol
	}
	return ia.ID < ib.ID
}

func (e *rollEngine) best(cands []int) int {
	best := -1
	for _, i := range cands {
		if best < 0 || e.better(i, best) {
			best = i
		}
	}
	return best
}

// preferOutside narrows cands to the ones outside the expiry window when there are any.
func (e *rollEngine) preferOutside(cands []int) []int {
	if e.rule.ExpiryDays <= 0 {
		return cands
	}
	var out []int
	for _, i := range cands {
		if !e.inWindow(i) {
			out = append(out, i)
		}
	}
	if len(out) == 0 {
		return cands
	}
	return out
}

func rollContains(list []int, x int) bool {
	for _, v := range list {
		if v == x {
			return true
		}
	}
	return false
}

// leads reports whether x leads h today.
func (e *rollEngine) leads(x, h int) bool {
	bx, _ := e.bar(x)
	bh, _ := e.bar(h)
	if bx.Volume <= bh.Volume {
		return false
	}
	return !e.useOI || bx.OI > bh.OI
}

// day processes one trading day; it reports true when the derivation cannot go on.
func (e *rollEngine) day(date int32, dayMS int64) (stop bool) {
	e.date = date
	e.useOI = false
	e.avail = e.avail[:0]
	for i, c := range e.cs {
		b, ok := c.bars[date]
		if !ok {
			continue
		}
		if b.OI > 0 {
			e.useOI = true
		}
		if !e.expired(i) {
			e.avail = append(e.avail, i)
		}
	}
	e.chosen = e.chosen[:0]
	for r := 0; r < e.rule.Rank; r++ {
		var next int
		var reason string
		if e.rule.Kind == RollKindCalendar {
			next, reason = e.calendarRank(r)
		} else {
			next, reason = e.leadRank(r)
		}
		prev := e.held[r]
		if next >= 0 && next != prev {
			if r == e.rule.Rank-1 {
				var eff int64
				var ok bool
				if reason == RollReasonInitial {
					eff, ok = e.rc.firstOpen(date)
				} else {
					eff, ok = e.rc.nextOpen(date)
				}
				if !ok {
					return true
				}
				e.out = append(e.out, e.switchOf(prev, next, dayMS, eff, reason))
			}
			e.held[r] = next
			e.streak[r] = nil
		}
		e.chosen = append(e.chosen, e.held[r])
	}
	for _, c := range e.cs {
		if b, ok := c.bars[date]; ok {
			c.lastClose = b.Close
		}
	}
	return false
}

func (e *rollEngine) switchOf(from, to int, dayMS, effMS int64, reason string) RollSwitch {
	sw := RollSwitch{DecisionMS: dayMS, EffectMS: effMS, To: e.cs[to].ins, Reason: reason}
	tb, _ := e.bar(to)
	sw.ToClose = tb.Close
	if from >= 0 {
		sw.From = e.cs[from].ins
		if b, ok := e.bar(from); ok {
			sw.FromClose = b.Close
		} else {
			sw.FromClose = e.cs[from].lastClose
		}
	}
	return sw
}

// leadRank decides the holder of rank r (0-based) for today: the contract to hold from tomorrow, or -1 for no change.
func (e *rollEngine) leadRank(r int) (next int, reason string) {
	var excl []int
	for _, i := range e.chosen {
		if i >= 0 {
			excl = append(excl, i)
		}
	}
	pool := make([]int, 0, len(e.avail))
	for _, i := range e.avail {
		if !rollContains(excl, i) {
			pool = append(pool, i)
		}
	}
	h := e.held[r]
	if h < 0 {
		if best := e.best(e.preferOutside(pool)); best >= 0 {
			return best, RollReasonInitial
		}
		return -1, ""
	}
	_, hasBar := e.bar(h)
	forced := !hasBar || e.expired(h)
	displaced := rollContains(excl, h)
	if forced || displaced {
		cands := pool
		if !displaced && !e.expired(h) {
			cands = e.laterThan(pool, h)
		}
		reason = RollReasonLead
		if forced {
			reason = RollReasonExpired
		}
		return e.best(e.preferOutside(cands)), reason
	}
	if e.inWindow(h) {
		var cands []int
		for _, x := range e.laterThan(pool, h) {
			if !e.inWindow(x) {
				cands = append(cands, x)
			}
		}
		if best := e.best(cands); best >= 0 {
			return best, RollReasonExpiry
		}
	}
	next = -1
	streak := make(map[int]int)
	var qualified []int
	for _, x := range e.laterThan(pool, h) {
		if e.inWindow(x) || !e.leads(x, h) {
			continue
		}
		streak[x] = e.streak[r][x] + 1
		if streak[x] >= e.rule.LeadDays {
			qualified = append(qualified, x)
		}
	}
	e.streak[r] = streak
	if best := e.best(qualified); best >= 0 {
		return best, RollReasonLead
	}
	return -1, ""
}

// laterThan returns the contracts of pool other than h that may follow h.
func (e *rollEngine) laterThan(pool []int, h int) []int {
	var out []int
	for _, x := range pool {
		if x != h && e.later(x, h) {
			out = append(out, x)
		}
	}
	return out
}

// calendarRank decides the holder of rank r (0-based) of the calendar kind.
func (e *rollEngine) calendarRank(r int) (next int, reason string) {
	var pool []int
	for _, i := range e.avail {
		if e.cs[i].expDate > 0 && !e.inWindow(i) {
			pool = append(pool, i) // e.cs is sorted by expiry, so is pool
		}
	}
	if r >= len(pool) {
		return -1, ""
	}
	target := pool[r]
	h := e.held[r]
	if h < 0 {
		return target, RollReasonInitial
	}
	if target == h {
		return -1, ""
	}
	_, hasBar := e.bar(h)
	if !hasBar || e.expired(h) {
		return target, RollReasonExpired
	}
	if e.cs[target].ins.Expiry > e.cs[h].ins.Expiry {
		return target, RollReasonExpiry
	}
	return -1, ""
}

// RollPoints converts switches to adjustment points: SubID = To.ID, Ins = To, Share 1, and the cumulative backward
// factor Factor_new = Factor_old * FromClose / ToClose (the first point of a table has Factor 1; a step is 1 when
// a close is unknown). prev is the newest stored point when the switches extend a stored table, nil otherwise.
func RollPoints(switches []RollSwitch, prev *AdjPoint) []AdjPoint {
	factor := 1.0
	if prev != nil {
		factor = prev.factor()
	}
	out := make([]AdjPoint, 0, len(switches))
	for _, sw := range switches {
		if sw.To == nil {
			continue
		}
		if sw.From != nil && sw.FromClose > 0 && sw.ToClose > 0 {
			factor *= sw.FromClose / sw.ToClose
		}
		out = append(out, AdjPoint{StartMS: sw.EffectMS, Factor: factor, Share: 1, SubID: sw.To.ID, Ins: sw.To})
	}
	return out
}
