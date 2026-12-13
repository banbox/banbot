package biz

// Options and bonds in the live fake venue (live_fake_venue_*_test.go), the venue side and the US equity world.
//
// Venue side (fvVenue.ext): a broker books an option premium and a bond purchase in cash, holds a margin for a
// written option and, on its own schedule, expires / assigns / exercises options, pays coupons and redeems bonds.
// Those events are driven by test helpers (expire, assign, exercise, coupon, redeem), the engine clock is driven
// by the bars fed through fvBar as everywhere else.
//
// World: newFVUSWorld builds a US equity world (XNYS regular 9:30-16:00 New York, USD): the underlying AAPL, a call
// and a put on it (multiplier 100) and a US Treasury note. It lives in 2030 for the same reason the other worlds do
// (the Hub judges signal age against the wall clock).

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

// fvOption is the contract of an option the venue lists.
type fvOption struct {
	Underlying string // symbol of the underlying at the venue
	Right      string // banexg.OptionCall / OptionPut
	Strike     float64
	Multiplier float64
	ExpiryMS   int64
	// Physical: exercise / assignment / ITM expiry deliver the underlying at the strike; else cash at the intrinsic
	Physical bool
	American bool
}

// fvExt is an option or a bond of the venue.
type fvExt struct {
	opt  *fvOption
	bond *execution.BondTerms
	// accrued overrides the accrued interest per unit of quantity a bond buyer pays (0 = computed from the terms to
	// the settlement date, the next business day)
	accrued float64
	// fee overrides the venue fee of a fill (nil = the default of the kind, which mirrors the rule profile)
	fee func(side string, qty, price float64) float64
}

func (v *fvVenue) extLocked(symbol string) *fvExt {
	if v.ext == nil {
		v.ext = map[string]*fvExt{}
	}
	x := v.ext[symbol]
	if x == nil {
		x = &fvExt{}
		v.ext[symbol] = x
	}
	return x
}

// declareOption lists an option at the venue.
func (v *fvVenue) declareOption(symbol string, o fvOption) {
	v.mu.Lock()
	v.extLocked(symbol).opt = &o
	v.mu.Unlock()
}

// declareBond lists a bond at the venue.
func (v *fvVenue) declareBond(symbol string, terms execution.BondTerms) {
	v.mu.Lock()
	v.extLocked(symbol).bond = &terms
	v.mu.Unlock()
}

// setAccrued fixes the accrued interest per unit of quantity a bond buyer pays (instead of computing it).
func (v *fvVenue) setAccrued(symbol string, perUnit float64) {
	v.mu.Lock()
	v.extLocked(symbol).accrued = perUnit
	v.mu.Unlock()
}

// setFee replaces the venue fee of an option / bond.
func (v *fvVenue) setFee(symbol string, fee func(side string, qty, price float64) float64) {
	v.mu.Lock()
	v.extLocked(symbol).fee = fee
	v.mu.Unlock()
}

func fvCeilCent(x float64) float64 { return math.Ceil(x*100-1e-9) / 100 }

// extFee is the fee of a fill: options pay the per-contract commission (min 1.00 per order) and, on a sale, the
// SEC fee (27.80 per million, rounded up to the cent); bonds pay 0.2 basis points of the clean value, minimum 5.
func (v *fvVenue) extFee(x *fvExt, side string, qty, price float64) float64 {
	if x.fee != nil {
		return x.fee(side, qty, price)
	}
	switch {
	case x.opt != nil:
		fee := math.Max(0.65*qty, 1)
		if side == banexg.OdSideSell {
			fee += fvCeilCent(price * x.opt.Multiplier * qty * 27.8e-6)
		}
		return fee
	case x.bond != nil:
		return math.Max(5, qty*price/100*0.00002)
	}
	return 0
}

// settleDayMS is the settlement time of a trade made at atMS: the next business day (T+1).
func fvSettleDayMS(atMS int64, loc *time.Location) int64 {
	d := time.UnixMilli(atMS).In(loc).AddDate(0, 0, 1)
	for d.Weekday() == time.Saturday || d.Weekday() == time.Sunday {
		d = d.AddDate(0, 0, 1)
	}
	return d.UnixMilli()
}

// extFillLocked books the cash of an option / bond fill and returns the fee. delta is the signed quantity.
func (v *fvVenue) extFillLocked(x *fvExt, od *banexg.Order, delta, price float64) float64 {
	fee := v.extFee(x, od.Side, od.Amount, price)
	switch {
	case x.opt != nil:
		v.cash -= delta * price * x.opt.Multiplier
	case x.bond != nil:
		per := x.accrued
		if per == 0 {
			loc, _ := time.LoadLocation(x.bond.Zone)
			if loc == nil {
				loc = time.UTC
			}
			if a, err := x.bond.AccruedPerUnit(fvSettleDayMS(v.nowMS(), loc)); err == nil {
				per = a
			}
		}
		v.cash -= delta * (price/100 + per)
	}
	v.cash -= fee
	return fee
}

// optionMarginLocked is the initial margin the venue holds for the written options: per share premium + max(20% of
// the underlying - the out-of-the-money amount, 10% of the underlying (calls) or the strike (puts)).
func (v *fvVenue) optionMarginLocked() float64 {
	total := 0.0
	for symbol, x := range v.ext {
		pos := v.pos[symbol]
		if x.opt == nil || pos >= 0 {
			continue
		}
		o, s, premium := x.opt, v.prices[x.opt.Underlying], v.prices[symbol]
		otm := math.Max(o.Strike-s, 0)
		floor := 0.1 * s
		if o.Right == banexg.OptionPut {
			otm = math.Max(s-o.Strike, 0)
			floor = 0.1 * o.Strike
		}
		total += (premium + math.Max(0.2*s-otm, floor)) * o.Multiplier * -pos
	}
	return total
}

// optionMargin is the initial margin the venue holds now.
func (v *fvVenue) optionMargin() float64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.optionMarginLocked()
}

// extBalanceLocked adds the margin view of the venue to a balance answer: Used = margin, Free = cash - margin.
func (v *fvVenue) extBalanceLocked(b *banexg.Balances) {
	if len(v.ext) == 0 {
		return
	}
	margin := v.optionMarginLocked()
	// a broker reports its cash to a fixed precision: the float noise of summed fills is not part of the fact
	cash := math.Round(v.cash*1e6) / 1e6
	b.Total = map[string]float64{v.currency: cash}
	b.Used = map[string]float64{v.currency: margin}
	b.Free = map[string]float64{v.currency: cash - margin}
	b.Assets = map[string]*banexg.Asset{v.currency: {Code: v.currency, Total: cash, Used: margin, Free: cash - margin,
		Equity: cash, Margin: margin, MarginFree: cash - margin}}
}

// cashNow is the venue cash.
func (v *fvVenue) cashNow() float64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.cash
}

// settleOptionLocked removes qty contracts (signed like the position: long > 0) of an option at the fixing: cash
// at the intrinsic value, or the underlying delivered at the strike. It returns the cash booked.
func (v *fvVenue) settleOptionLocked(symbol string, x *fvExt, qty, fixing float64) float64 {
	o := x.opt
	intrinsic := math.Max(fixing-o.Strike, 0)
	if o.Right == banexg.OptionPut {
		intrinsic = math.Max(o.Strike-fixing, 0)
	}
	before := v.cash
	switch {
	case intrinsic == 0:
	case !o.Physical:
		v.cash += qty * intrinsic * o.Multiplier
	case o.Right == banexg.OptionCall:
		v.pos[o.Underlying] += qty * o.Multiplier
		v.cash -= qty * o.Multiplier * o.Strike
	default:
		v.pos[o.Underlying] -= qty * o.Multiplier
		v.cash += qty * o.Multiplier * o.Strike
	}
	v.pos[symbol] -= qty
	if v.changed == nil {
		v.changed = map[string]int64{}
	}
	v.changed[symbol], v.changed[o.Underlying] = v.nowMS(), v.nowMS()
	return v.cash - before
}

func (v *fvVenue) optionOf(symbol string) *fvExt {
	x := v.ext[symbol]
	if x == nil || x.opt == nil {
		panic(fmt.Sprintf("fake venue: %s is not a listed option", symbol))
	}
	return x
}

// expire expires the whole position of an option at the fixing (the underlying's official close): in the money it
// is cash settled (credit for a long, debit for a short) or delivered when the option is physical; out of the
// money it just disappears. It returns the cash booked.
func (v *fvVenue) expire(symbol string, fixing float64) float64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	x := v.optionOf(symbol)
	qty := v.pos[symbol]
	if qty == 0 {
		return 0
	}
	return v.settleOptionLocked(symbol, x, qty, fixing)
}

// assign assigns contracts of a SHORT option position at the fixing (cash debit, or the physical delivery of the
// underlying at the strike); it reports false when the venue holds fewer short contracts.
func (v *fvVenue) assign(symbol string, fixing, contracts float64) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	x := v.optionOf(symbol)
	if contracts <= 0 || -v.pos[symbol] < contracts-1e-9 {
		return false
	}
	v.settleOptionLocked(symbol, x, -contracts, fixing)
	return true
}

// exercise exercises contracts of a LONG option position early (American style); it reports false when the venue
// holds fewer long contracts or the option is European.
func (v *fvVenue) exercise(symbol string, fixing, contracts float64) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	x := v.optionOf(symbol)
	if contracts <= 0 || v.pos[symbol] < contracts-1e-9 || !x.opt.American {
		return false
	}
	v.settleOptionLocked(symbol, x, contracts, fixing)
	return true
}

// coupon pays perUnit of cash per unit of quantity held of a bond (the pay date's coupon) and returns the cash.
func (v *fvVenue) coupon(symbol string, perUnit float64) float64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	amount := v.pos[symbol] * perUnit
	v.cash += amount
	return amount
}

// redeem redeems a bond at par (quantity is in face units) with its final coupon: the position is removed, the
// face and the last interest credited. It returns the face.
func (v *fvVenue) redeem(symbol string) float64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	qty := v.pos[symbol]
	v.cash += qty
	if x := v.ext[symbol]; x != nil && x.bond != nil {
		v.cash += qty * x.bond.CouponPerUnit()
	}
	v.pos[symbol] = 0
	if v.changed == nil {
		v.changed = map[string]int64{}
	}
	v.changed[symbol] = v.nowMS()
	return qty
}

// ---- the US equity world ----

const (
	fvUSAccount = "acc-usstock"
	fvUSBroker  = "fv-usbroker"
	fvUSData    = "fv-usdata"
	fvUSTz      = "America/New_York"

	fvUSStock = "AAPL"
	fvUSCall  = "AAPL300614C"
	fvUSPut   = "AAPL300614P"
	fvUSBond  = "UST4-2030"

	// the strike of both options
	fvUSStrike = 100.0
)

// fvUSProfile is the US equity world (fvWorld.us).
type fvUSProfile struct {
	data, broker, tz, currency, startAt string
	pairs                               []string
	physical                            bool // options deliver the underlying (default cash settled)
	american                            bool
	optionOverride                      string // rule override of the options (profile.ParsePatch)
	autoClose                           bool   // physical options keep the profile's auto_close policy
}

func fvUSMS(t testing.TB, at string) int64 {
	loc, err := time.LoadLocation(fvUSTz)
	if err != nil {
		t.Fatal(err)
	}
	ts, err := time.ParseInLocation("2006-01-02 15:04", at, loc)
	if err != nil {
		t.Fatal(err)
	}
	return ts.UnixMilli()
}

// fvUSBondTerms are the terms of the Treasury note: face 1000, 4% semi-annual ACT/ACT, maturity 2030-11-15, quantity
// in face units, clean quotes.
func fvUSBondTerms(t testing.TB) execution.BondTerms {
	return execution.BondTerms{Face: 1000, Coupon: 0.04, Freq: 2, IssueMS: fvUSMS(t, "2023-02-15 00:00"), MaturityMS: fvUSMS(t, "2030-11-15 00:00"),
		DayCount: "ACT/ACT", QtyUnit: banexg.BondQtyFace, QuoteMode: banexg.BondQuoteClean, Zone: fvUSTz}
}

// fvUSSpec is the account of the US world: USD, the underlying, a call, a put and the note.
func fvUSSpec() fvAccountSpec {
	return fvAccountSpec{Name: fvUSAccount, Venue: fvUSBroker, Currency: "USD", Cash: 100_000,
		Symbols: []string{fvUSStock, fvUSCall, fvUSPut, fvUSBond}}
}

// newFVUSWorld is a world of the US equity account(s) only, in New York time, starting 2030-03-01 08:00 NY. The
// options are cash settled; mutate w.us (physical / american) before w.start for another contract.
func newFVUSWorld(t *testing.T, specs []fvAccountSpec) *fvWorld {
	t.Helper()
	loc, err := time.LoadLocation(fvUSTz)
	if err != nil {
		t.Fatal(err)
	}
	w := &fvWorld{t: t, dir: t.TempDir(), venues: map[string]*fvVenue{}, specs: specs, funded: map[string]bool{}, loc: loc, prices: map[string]float64{}}
	w.us = &fvUSProfile{data: fvUSData, broker: fvUSBroker, tz: fvUSTz, currency: "USD", startAt: "2030-03-01 08:00",
		pairs: []string{fvUSStock, fvUSCall, fvUSPut, fvUSBond}}
	for _, s := range specs {
		w.venues[s.Venue] = newFVVenue(s.Venue, s.Currency, s.Cash, w.nowMS)
	}
	return w
}

func (p *fvUSProfile) calendar(t testing.TB) *calendar.Calendar {
	cal, err := calendar.NewFromTemplates(calendar.TemplateSpec{TZ: fvUSTz, From: 20300101, To: 20301231,
		Sessions: []calendar.Template{{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 16 * 60}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return cal
}

func (p *fvUSProfile) instruments(t testing.TB) []*orm.Instrument {
	expiry := fvUSMS(t, "2030-06-14 16:00")
	delivery := "cash"
	if p.physical {
		delivery = "physical"
	}
	// a live account whose venue delivers exercises into the underlying: the ledger's exercise policy matches the broker
	override := p.optionOverride
	if p.physical && !p.autoClose {
		override = "{settlement: {exercise_policy: exercise}}"
	}
	opt := func(symbol, right, typ string) *orm.Instrument {
		return &orm.Instrument{RuleOverrides: override, Symbol: symbol, Scope: p.data, Asset: banexg.AssetStock, Kind: orm.KindOption, Base: "AAPL", Quote: "USD", Settle: "USD",
			Multiplier: 100, Tick: 0.01, Lot: 1, CalendarID: "XNYS", TZ: fvUSTz, Strike: fvUSStrike, OptType: typ, Expiry: expiry,
			Rules: orm.InsRules{QtyStep: 1, Underlying: fvUSStock, Delivery: delivery}}
	}
	return []*orm.Instrument{
		{Symbol: fvUSStock, Scope: p.data, Asset: banexg.AssetStock, Kind: orm.KindSpot, Base: "AAPL", Quote: "USD", Settle: "USD",
			Multiplier: 1, Tick: 0.01, Lot: 1, CalendarID: "XNYS", TZ: fvUSTz, Rules: orm.InsRules{QtyStep: 1}},
		opt(fvUSCall, "C", banexg.OptionCall), opt(fvUSPut, "P", banexg.OptionPut),
		{Symbol: fvUSBond, Scope: p.data, Asset: banexg.AssetBond, Kind: orm.KindSpot, Base: fvUSBond, Quote: "USD", Settle: "USD",
			Tick: 0.001, Lot: 1, CalendarID: "XNYS", TZ: fvUSTz, Rules: orm.InsRules{QtyStep: 1}},
	}
}

// patchMarkets turns the generic markets of the catalog instruments into what a broker lists: options with
// strike, type, expiry, exercise style, the underlying's raw id and the multiplier; the bond with its BondInfo.
func (p *fvUSProfile) patchMarkets(mkts map[string]*banexg.Market, inss []*orm.Instrument) {
	exercise := banexg.ExerciseEuropean
	if p.american {
		exercise = banexg.ExerciseAmerican
	}
	for _, ins := range inss {
		m := mkts[ins.Symbol]
		m.Type, m.Asset, m.Linear, m.Contract = banexg.MarketSpot, ins.Asset, false, false
		m.Spot, m.ContractSize = true, 1
		m.TimeZone = fvUSTz
		switch {
		case ins.Kind == orm.KindOption:
			m.Type, m.Option, m.Spot, m.Contract, m.ContractSize = banexg.MarketOption, true, false, true, ins.Multiplier
			m.Strike, m.OptionType, m.Expiry, m.Exercise, m.Underlying = ins.Strike, ins.OptType, ins.Expiry, exercise, fvUSStock
		case ins.Asset == banexg.AssetBond:
			m.Bond = &banexg.BondInfo{Symbol: ins.Symbol, Currency: "USD", FaceValue: 1000, Coupon: 0.04, CouponFreq: 2,
				IssueTime: fvUSMSRaw(fvUSTz, "2023-02-15 00:00"), Maturity: fvUSMSRaw(fvUSTz, "2030-11-15 00:00"), DayCount: "ACT/ACT",
				QtyUnit: banexg.BondQtyFace, QuoteMode: banexg.BondQuoteClean}
			m.Expiry = m.Bond.Maturity
		}
	}
}

func fvUSMSRaw(tz, at string) int64 {
	loc, _ := time.LoadLocation(tz)
	ts, _ := time.ParseInLocation("2006-01-02 15:04", at, loc)
	return ts.UnixMilli()
}

// addMarket binds the market of the US account: data and trading on the broker, stocks, options and bonds.
func (p *fvUSProfile) addMarket(markets *exg.Markets, data banexg.BanExchange, broker *fvVenue) {
	// a market names one rule profile: stocks and options follow us_stock, bonds their own
	markets.AddMarket(&exg.MarketCtx{Label: "usstock", Profile: "us_stock", Type: banexg.MarketSpot, Assets: []string{banexg.AssetStock},
		Kinds: []string{"spot", "option"}, Accounts: []string{fvUSAccount}}, data, broker)
	markets.AddMarket(&exg.MarketCtx{Label: "usbond", Profile: "bond", Type: banexg.MarketSpot, Assets: []string{banexg.AssetBond},
		Kinds: []string{"spot"}, Accounts: []string{fvUSAccount}}, data, broker)
}

// patchSpec adds the option / bond terms to the execution unit of an instrument, as the real account construction
// does from the market metadata (BanexgRules.UnderlyingID = the ledger id of the underlying = its symbol).
func (p *fvUSProfile) patchSpec(ins *orm.Instrument, spec *execution.InstrumentSpec) {
	switch {
	case ins.Kind == orm.KindOption:
		exercise := banexg.ExerciseEuropean
		if p.american {
			exercise = banexg.ExerciseAmerican
		}
		spec.Option = &execution.EuropeanOption{UnderlyingID: fvUSStock, Right: ins.OptType, Strike: dnum.NewFromFloat(ins.Strike),
			ExpiryMS: ins.Expiry, Exercise: exercise}
	case ins.Asset == banexg.AssetBond:
		terms := execution.BondTerms{Face: 1000, Coupon: 0.04, Freq: 2, IssueMS: fvUSMSRaw(fvUSTz, "2023-02-15 00:00"),
			MaturityMS: fvUSMSRaw(fvUSTz, "2030-11-15 00:00"), DayCount: "ACT/ACT", QtyUnit: banexg.BondQtyFace,
			QuoteMode: banexg.BondQuoteClean, Zone: fvUSTz}
		spec.Bond = &terms
	}
}

// fvUSDeclare lists the options and the bond of the world at its broker: the venue then books their cash.
func (w *fvWorld) fvUSDeclare() {
	v := w.venues[w.us.broker]
	for _, symbol := range []string{fvUSCall, fvUSPut} {
		right := banexg.OptionCall
		if symbol == fvUSPut {
			right = banexg.OptionPut
		}
		v.declareOption(symbol, fvOption{Underlying: fvUSStock, Right: right, Strike: fvUSStrike, Multiplier: 100,
			ExpiryMS: fvUSMSRaw(fvUSTz, "2030-06-14 16:00"), Physical: w.us.physical, American: w.us.american})
	}
	v.declareBond(fvUSBond, fvUSBondTerms(w.t))
}

// calendarSource is the trading calendar lookup of the world (execution.CalendarSource) for the account store of
// a bond that settles on T+N; the host wires it with LedgerEnv.SetCalendars.
func (rt *fvRuntime) calendarSource() execution.CalendarSource {
	return func(id string) (*calendar.Calendar, bool) {
		return rt.symbols.Calendars().ByID(id)
	}
}
