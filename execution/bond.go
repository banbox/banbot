package execution

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/pricing"
)

// Bond quantity units of BondTerms.QtyUnit.
const (
	BondQtyFace  = "face"  // quantity counts units of face value, the price is per 100 of face
	BondQtyBonds = "bonds" // quantity counts bonds of Face each, the price is per 100 of face
)

// BondTerms are the static terms of a bond the ledger needs to book its interest: the coupon schedule, the
// accrued interest of a trade or a valuation, and the redemption. They come from the instrument master
// (banexg.BondInfo), never from the symbol. An instrument without terms is a plain cash instrument.
//
// The schedule is regular and generated backwards from the maturity (pricing.Bond.CouponDates); irregular first
// or last coupons are not modelled. Dates are civil dates of Zone.
type BondTerms struct {
	Face       float64 // face value of one bond, in the settlement currency
	Coupon     float64 // annual coupon rate, 0.045 = 4.5%; 0 for a zero-coupon bond or bill
	Freq       int     // coupons per year, 0 for a zero-coupon bond
	IssueMS    int64
	MaturityMS int64
	DayCount   string // "ACT/ACT", "ACT/360", "30/360", ... (pricing.ParseDayCount)
	// QtyUnit is BondQtyFace or BondQtyBonds; "" means the venue does not document it and the face-amount
	// convention of the rule profile applies (Known reports that).
	QtyUnit string `json:",omitempty"`
	// Zone is the IANA time zone whose civil dates the terms are in; "" is UTC.
	Zone string `json:",omitempty"`
	// QuoteMode is BondQuoteClean or BondQuoteDirty, what the venue's prices are (banexg.BondInfo.QuoteMode);
	// "" means undocumented and the rule profile's convention (clean, settlement.accrued) applies.
	QuoteMode string `json:",omitempty"`
}

// BondInfo.QuoteMode values (banexg.BondQuoteClean / BondQuoteDirty).
const (
	BondQuoteClean = "clean"
	BondQuoteDirty = "dirty"
)

// Known reports whether the quantity unit was documented by the data source. A false value means the
// profile's face-amount convention is an assumption that reports should flag.
func (t BondTerms) Known() bool { return t.QtyUnit == BondQtyFace || t.QtyUnit == BondQtyBonds }

// Validate checks the terms.
func (t BondTerms) Validate() error {
	if _, _, err := t.bond(); err != nil {
		return err
	}
	if t.QtyUnit != "" && !t.Known() {
		return fmt.Errorf("execution: bond quantity unit %q is not face or bonds", t.QtyUnit)
	}
	if t.QuoteMode != "" && t.QuoteMode != BondQuoteClean && t.QuoteMode != BondQuoteDirty {
		return fmt.Errorf("execution: bond quote mode %q is not clean or dirty", t.QuoteMode)
	}
	return nil
}

func (t BondTerms) location() (*time.Location, error) {
	if t.Zone == "" {
		return time.UTC, nil
	}
	return time.LoadLocation(t.Zone)
}

// unitFace is the face value one quantity unit stands for: 1 when the quantity counts units of face value,
// Face when it counts bonds.
func (t BondTerms) unitFace() float64 {
	if t.QtyUnit == BondQtyBonds {
		return t.Face
	}
	return 1
}

func (t BondTerms) bond() (pricing.Bond, *time.Location, error) {
	var none pricing.Bond
	if !(t.Face > 0) || math.IsInf(t.Face, 0) || t.Coupon < 0 || math.IsNaN(t.Coupon) || t.IssueMS <= 0 || t.MaturityMS <= t.IssueMS {
		return none, nil, errors.New("execution: bond terms need a face value, an issue time before the maturity and a nonnegative coupon")
	}
	loc, err := t.location()
	if err != nil {
		return none, nil, fmt.Errorf("execution: bond time zone: %w", err)
	}
	dc, err := pricing.ParseDayCount(t.DayCount)
	if err != nil {
		return none, nil, fmt.Errorf("execution: bond day count: %w", err)
	}
	b := pricing.Bond{Face: t.unitFace(), Coupon: t.Coupon, Freq: t.Freq,
		Issue: pricing.DateOf(time.UnixMilli(t.IssueMS).In(loc)), Maturity: pricing.DateOf(time.UnixMilli(t.MaturityMS).In(loc)), DayCount: dc}
	if err := b.Valid(); err != nil {
		return none, nil, err
	}
	return b, loc, nil
}

// Pricing returns the pricing.Bond of the terms (Face = one bond when the quantity counts bonds, else 1 unit
// of face value) and the settlement date of an instant, for strategies and tests that price the bond.
func (t BondTerms) Pricing() (pricing.Bond, *time.Location, error) { return t.bond() }

// AccruedPerUnit is the accrued interest of one quantity unit at the civil date of atMS (the settlement date of
// a trade, or the valuation date), in the settlement currency. Zero for a zero-coupon bond and outside
// [issue, maturity).
func (t BondTerms) AccruedPerUnit(atMS int64) (float64, error) {
	b, loc, err := t.bond()
	if err != nil {
		return 0, err
	}
	return b.AccruedInterest(pricing.DateOf(time.UnixMilli(atMS).In(loc))), nil
}

// CouponPerUnit is the cash coupon paid per quantity unit and period.
func (t BondTerms) CouponPerUnit() float64 {
	if t.Freq <= 0 {
		return 0
	}
	return t.unitFace() * t.Coupon / float64(t.Freq)
}

// BondCoupon is one scheduled interest payment.
type BondCoupon struct {
	AtMS    int64   // start of the payment date in the terms' zone
	PerUnit float64 // cash per quantity unit
}

// Coupons lists the payments with a payment date in (afterMS, untilMS] ascending; the last one is paid on the
// maturity date together with the redemption.
func (t BondTerms) Coupons(afterMS, untilMS int64) ([]BondCoupon, error) {
	b, loc, err := t.bond()
	if err != nil {
		return nil, err
	}
	if t.Freq <= 0 {
		return nil, nil
	}
	var out []BondCoupon
	per := t.CouponPerUnit()
	for _, d := range b.CouponDates() {
		y, m, day := d.YMD()
		at := time.Date(y, m, day, 0, 0, 0, 0, loc).UnixMilli()
		if at > afterMS && at <= untilMS {
			out = append(out, BondCoupon{AtMS: at, PerUnit: per})
		}
	}
	return out, nil
}

// MaturityAtMS is the start of the maturity date in the terms' zone, the time of the final payments.
func (t BondTerms) MaturityAtMS() int64 {
	loc, err := t.location()
	if err != nil {
		return t.MaturityMS
	}
	y, m, d := time.UnixMilli(t.MaturityMS).In(loc).Date()
	return time.Date(y, m, d, 0, 0, 0, 0, loc).UnixMilli()
}

// accruedValue is the interest accrued at the book's valuation time on a bond position, in the settlement
// currency: long units earn it, short units owe it.
func (b *Book) accruedValue(bi *bookInst, p *Position) (dnum.Dec, error) {
	if bi.Bond == nil || !bi.settle.Accrued || b.valuedAtMS <= 0 {
		return dnum.Zero, nil
	}
	net := p.Long.Total() - p.Short.Total()
	if net == 0 {
		return dnum.Zero, nil
	}
	key := b.valuedAtMS / accruedCacheMS
	if bi.accrKey != key+1 {
		per, err := bi.Bond.AccruedPerUnit(b.valuedAtMS)
		if err != nil {
			return dnum.Zero, err
		}
		bi.accrKey, bi.accrPer = key+1, dnum.NewFromFloat(per)
	}
	return bi.accrPer.Mul(dnum.NewFromInt(net)).Mul(bi.QuantityStep).Round(bi.MoneyScale), nil
}

// accruedCacheMS is the granularity at which a bond's accrued interest per unit is cached: it only changes at
// the civil date boundary.
const accruedCacheMS = 15 * 60 * 1000

// SetValuationTime sets the instant bond interest is accrued to when the account is valued (Value). 0, the
// default, leaves accrued interest out of the value.
func (b *Book) SetValuationTime(ms int64) {
	if old := b.valuedAtMS; b.agg != nil && ((old <= 0) != (ms <= 0) || old/accruedCacheMS != ms/accruedCacheMS) {
		// the accrued interest of every held bond moves with the bucket of the valuation time
		for id := range b.agg.bonds {
			b.agg.dirty[id] = struct{}{}
		}
	}
	b.valuedAtMS = ms
}

// AccruedInterest is the interest accrued at atMS on the position of a bond instrument (the sum over long
// units, less the short units), in its settlement currency.
func (b *Book) AccruedInterest(id string, atMS int64) (dnum.Dec, error) {
	bi, err := b.inst(id)
	if err != nil {
		return dnum.Zero, err
	}
	if bi.Bond == nil {
		return dnum.Zero, notApplicable(bi, "accrued interest")
	}
	p, err := b.position(bi)
	if err != nil {
		return dnum.Zero, err
	}
	per, err := bi.Bond.AccruedPerUnit(atMS)
	if err != nil {
		return dnum.Zero, err
	}
	net := p.Long.Total() - p.Short.Total()
	return dnum.NewFromFloat(per).Mul(dnum.NewFromInt(net)).Mul(bi.QuantityStep).Round(bi.MoneyScale), nil
}

// ErrCalendarUnknown marks a bond trade whose settlement date cannot be computed: the instrument settles on
// T+N and the account has no trading calendar for it. The accrued interest of the trade would be a guess, so
// the fill is not booked (it is retried once the calendar is wired).
var ErrCalendarUnknown = errors.New("execution: the trading calendar of a bond settling on T+N is unknown")

// CalendarSource resolves a trading calendar by the instrument's calendar id (false = unknown id).
type CalendarSource func(id string) (*calendar.Calendar, bool)

// calendars is the calendar lookup of the LedgerEnv (and the paper venue), set by the host.
type calendars struct {
	mu  sync.RWMutex
	src CalendarSource
}

func (c *calendars) set(src CalendarSource) {
	c.mu.Lock()
	c.src = src
	c.mu.Unlock()
}

func (c *calendars) get(id string) (*calendar.Calendar, bool) {
	c.mu.RLock()
	src := c.src
	c.mu.RUnlock()
	if src == nil || id == "" || id == calendar.FullDayID {
		return nil, false
	}
	return src(id)
}

// SettleTimeMS is the settlement time of a trade made at atMS on cal: N trading days later, else atMS.
// ok is false when N > 0 and the calendar cannot say.
func SettleTimeMS(cal *calendar.Calendar, cashDays int, atMS int64) (int64, bool) {
	if cashDays <= 0 {
		return atMS, true
	}
	if cal == nil {
		return atMS, false
	}
	date, ok := cal.TradingDay(atMS)
	if !ok {
		return atMS, false
	}
	at := atMS
	for i := 0; i < cashDays; i++ {
		next, ok := cal.NextOpen(at + 1)
		for ok {
			d, dok := cal.TradingDay(next)
			if dok && d != date {
				date, at = d, next
				break
			}
			next, ok = cal.NextOpen(next + 1)
		}
		if !ok {
			return atMS, false
		}
	}
	return at, true
}

// bondTradeAccrued is the interest a trade of steps at atMS pays (buy) or receives (sell), counted to the
// settlement date, rounded to the money scale: the Book's Trade.Accrued. It is zero for an instrument without
// bond terms or whose rules do not quote clean prices (settlement.accrued).
func bondTradeAccrued(inst Instrument, cals *calendars, steps, atMS int64) (dnum.Dec, error) {
	if inst.Bond == nil || atMS <= 0 || !inst.settlement().Accrued {
		return dnum.Zero, nil
	}
	cal, _ := cals.get(inst.Calendar)
	at, ok := SettleTimeMS(cal, inst.settlement().CashDays, atMS)
	if !ok {
		return dnum.Zero, fmt.Errorf("%w: %s", ErrCalendarUnknown, inst.ID)
	}
	per, err := inst.Bond.AccruedPerUnit(at)
	if err != nil {
		return dnum.Zero, err
	}
	if !(per > 0) {
		return dnum.Zero, nil
	}
	return dnum.NewFromFloat(per).Mul(dnum.NewFromInt(steps)).Mul(inst.QuantityStep).Round(inst.MoneyScale), nil
}

// fillAccrued is the accrued interest of a bond fill and the clean notional the Book books it with. The venue's
// own figure (FillReport.Accrued, incremental reports) wins over the model. A venue that quotes dirty prices
// (BondTerms.QuoteMode) has the interest inside its price: the clean cost is the reported cost less it.
func (s *Store) fillAccrued(inst Instrument, report FillReport, steps int64, cost dnum.Dec) (accrued, clean dnum.Dec, err error) {
	clean = cost
	if inst.Bond == nil || !inst.settlement().Accrued {
		return dnum.Zero, clean, nil
	}
	accrued = report.Accrued
	if !report.Cumulative && accrued.IsPositive() {
		accrued = accrued.Round(inst.MoneyScale)
	} else if accrued, err = bondTradeAccrued(inst, s.Env().Calendars(), steps, report.AtMS); err != nil {
		return dnum.Zero, cost, err
	}
	if inst.Bond.QuoteMode == BondQuoteDirty {
		clean = cost.Sub(accrued)
		if !clean.IsPositive() {
			return dnum.Zero, cost, errors.New("execution: dirty bond fill is smaller than its accrued interest")
		}
	}
	return accrued, clean, nil
}
