package strat

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/pricing"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// Strategy access to the facts and analytics of options and bonds. The facts come from the instrument master
// and the bond_info series; the analytics are the pure functions of package pricing, bound to those facts.
// Nothing here trades: orders go through OpenOrder / CloseOrders like every other instrument.

// OptionFacts are the contract terms of an option instrument.
type OptionFacts struct {
	Instrument *orm.Instrument
	Underlying *orm.Instrument // nil when the underlying is not in the catalog
	Right      string          // banexg.OptionCall or banexg.OptionPut
	Strike     float64
	ExpiryMS   int64
	Multiplier float64 // underlying units per contract
	// Exercise is "european", "american", "bermudan" or "" (unknown); Delivery is "cash", "physical" or "" (the
	// ledger settles an unknown delivery in cash at the intrinsic value).
	Exercise string
	Delivery string
}

func (o OptionFacts) kind() pricing.OptionKind {
	if o.Right == banexg.OptionPut {
		return pricing.Put
	}
	return pricing.Call
}

// Years is the time to expiry in years (ACT/365) at atMS; 0 at or after the expiry.
func (o OptionFacts) Years(atMS int64) float64 {
	return math.Max(float64(o.ExpiryMS-atMS)/float64(365*24*3600*1000), 0)
}

// Intrinsic is the payoff per underlying unit at a spot price.
func (o OptionFacts) Intrinsic(spot float64) float64 {
	return pricing.Intrinsic(o.kind(), spot, o.Strike)
}

// Price is the Black-Scholes-Merton price per underlying unit: r the continuous risk-free rate, q the dividend
// yield, vol the annualised volatility (0.25 = 25%). Multiply by Multiplier for the premium of one contract.
func (o OptionFacts) Price(spot, vol, r, q float64, atMS int64) float64 {
	return pricing.BSM(o.kind(), spot, o.Strike, o.Years(atMS), r, q, vol)
}

// Greeks are the BSM sensitivities per underlying unit (scalings: pricing.Greeks).
func (o OptionFacts) Greeks(spot, vol, r, q float64, atMS int64) pricing.Greeks {
	return pricing.BSMGreeks(o.kind(), spot, o.Strike, o.Years(atMS), r, q, vol)
}

// ImpliedVol inverts the BSM price (per underlying unit). It errors when the price is outside the no-arbitrage
// bounds or the option has expired.
func (o OptionFacts) ImpliedVol(price, spot, r, q float64, atMS int64) (float64, error) {
	return pricing.ImpliedVolBSM(o.kind(), price, spot, o.Strike, o.Years(atMS), r, q)
}

// Option returns the terms of the job's instrument when it is an option, with its underlying resolved from the
// catalog. ok is false for any other instrument.
func (s *StratJob) Option() (OptionFacts, bool) {
	if s == nil || s.Ins == nil || s.Ins.Kind != orm.KindOption {
		return OptionFacts{}, false
	}
	out := OptionFacts{Instrument: s.Ins, Right: s.Ins.OptType, Strike: s.Ins.Strike, ExpiryMS: s.Ins.Expiry,
		Multiplier: s.Ins.Multiplier, Exercise: s.Ins.Rules.Exercise, Delivery: s.Ins.Rules.Delivery}
	if symbols := s.effectiveSymbols(); symbols != nil {
		out.Underlying = symbols.UnderlyingOf(s.Ins)
	}
	return out, true
}

// OptionChain lists the options of an underlying as listed at atMS (0 = the job's current time): by default of
// the job's instrument, or of the underlying of the job's option. q.UnderlyingSid and q.AtMS override. The
// chain is point-in-time (see catalog.Catalog.OptionChain); pass q.UnderlyingPrice for a moneyness window.
func (s *StratJob) OptionChain(q catalog.OptionChainQuery) ([]catalog.OptionContract, error) {
	symbols := s.effectiveSymbols()
	if s == nil || s.Ins == nil || symbols == nil {
		return nil, fmt.Errorf("option chain: the job has no instrument catalog")
	}
	if q.UnderlyingSid == 0 {
		q.UnderlyingSid = s.Ins.ID
		if s.Ins.Kind == orm.KindOption {
			if u := symbols.UnderlyingOf(s.Ins); u != nil {
				q.UnderlyingSid = u.ID
			}
		}
	}
	if q.AtMS == 0 {
		q.AtMS = s.NowMS()
	}
	return symbols.OptionChain(q)
}

// BondFacts are the stored terms of a bond (the bond_info series).
type BondFacts = refdata.BondFacts

// BondView binds the terms of a bond to the analytics of package pricing. Prices are per 100 of face; dates are
// civil dates of the bond's time zone.
type BondView struct {
	Facts BondFacts
	bond  pricing.Bond
	loc   *time.Location
}

func newBondView(facts BondFacts, zone string) (*BondView, error) {
	dc, err := pricing.ParseDayCount(facts.DayCount)
	if err != nil {
		return nil, err
	}
	loc := time.UTC
	if zone != "" {
		if loc, err = time.LoadLocation(zone); err != nil {
			return nil, err
		}
	}
	b := pricing.Bond{Face: facts.Face, Coupon: facts.Coupon, Freq: facts.Freq, DayCount: dc,
		Issue: pricing.DateOf(time.UnixMilli(facts.IssueMS).In(loc)), Maturity: pricing.DateOf(time.UnixMilli(facts.MaturityMS).In(loc))}
	if err := b.Valid(); err != nil {
		return nil, err
	}
	return &BondView{Facts: facts, bond: b, loc: loc}, nil
}

func (v *BondView) date(atMS int64) pricing.Date {
	return pricing.DateOf(time.UnixMilli(atMS).In(v.loc))
}

// AccruedPct is the accrued interest per 100 of face at atMS.
func (v *BondView) AccruedPct(atMS int64) float64 { return v.bond.AccruedPct(v.date(atMS)) }

// Yield is the yield to maturity (decimal, compounded at the coupon frequency) of a clean price per 100.
func (v *BondView) Yield(clean float64, atMS int64) (float64, error) {
	return v.bond.YieldFromPrice(v.date(atMS), clean)
}

// CleanPrice is the clean price per 100 for a yield.
func (v *BondView) CleanPrice(yield float64, atMS int64) float64 {
	return v.bond.CleanFromYield(v.date(atMS), yield)
}

// ModifiedDuration and Convexity at a yield.
func (v *BondView) ModifiedDuration(yield float64, atMS int64) float64 {
	return v.bond.ModifiedDuration(v.date(atMS), yield)
}
func (v *BondView) Convexity(yield float64, atMS int64) float64 {
	return v.bond.Convexity(v.date(atMS), yield)
}

// YearsToMaturity is the time to maturity in years (ACT/365).
func (v *BondView) YearsToMaturity(atMS int64) float64 {
	return math.Max(float64(v.Facts.MaturityMS-atMS)/float64(365*24*3600*1000), 0)
}

// CarryPct is the interest earned per 100 of face by holding from atMS for days calendar days: the accrual of the
// period plus the coupons paid in it (the price is assumed unchanged). Carry per year on a price is
// CarryPct * 365 / days / clean.
func (v *BondView) CarryPct(atMS int64, days int) float64 {
	from, to := v.date(atMS), v.date(atMS).AddDays(days)
	carry := v.bond.AccruedPct(to) - v.bond.AccruedPct(from)
	for _, cf := range v.bond.Cashflows(from) {
		if cf.Date.After(from) && !cf.Date.After(to) && cf.Date.Before(v.bond.Maturity) {
			carry += cf.Amount / v.bond.Face * 100
		}
	}
	return carry
}

// SetBondLoader replaces how jobs read the stored terms of a bond instrument. The default reads the bond_info
// series of the default series store.
func (s *State) SetBondLoader(load func(ins *orm.Instrument) (BondFacts, bool, error)) {
	if s != nil {
		s.bondLoad.Store(&load)
	}
}

// Bond returns the terms and analytics of the job's instrument when it is a bond with stored terms. A bond
// whose terms were never synced (bond_info series) returns ok false with the reason.
func (s *StratJob) Bond() (*BondView, bool, error) {
	if s == nil || s.Ins == nil || s.Ins.Asset != banexg.AssetBond {
		return nil, false, nil
	}
	var facts BondFacts
	var ok bool
	var err error
	if s.jobState() != nil {
		if load := s.jobState().bondLoad.Load(); load != nil && *load != nil {
			facts, ok, err = (*load)(s.Ins)
		} else {
			facts, ok, err = s.loadBondFacts()
		}
	} else {
		facts, ok, err = s.loadBondFacts()
	}
	if err != nil || !ok {
		return nil, false, err
	}
	view, err := newBondView(facts, s.Ins.TZ)
	if err != nil {
		return nil, false, err
	}
	return view, true, nil
}

// seriesStore is the series store of the job's runtime (the storage of its catalog).
func (s *StratJob) seriesStore() *series.SeriesStore {
	var symbols *catalog.Catalog
	if s.jobState() != nil {
		symbols = s.jobState().Symbols
	}
	return series.SeriesStoreOf(symbols)
}

func (s *StratJob) loadBondFacts() (BondFacts, bool, error) {
	facts, ok, err := refdata.LoadBondFacts(context.Background(), s.seriesStore(), s.Ins)
	if err != nil {
		return facts, false, err
	}
	return facts, ok, nil
}

// YieldCurve reads the curve of ins (refdata.YieldCurveInstrument) published by atMS (0 = the job's time) with
// linear interpolation between tenors: curve.AtTenor("7Y"), curve.At(years).
func (s *StratJob) YieldCurve(ins *orm.Instrument, atMS int64) (*pricing.Curve, *errs.Error) {
	if atMS == 0 {
		atMS = s.NowMS()
	}
	curve, _, err := refdata.LoadYieldCurve(context.Background(), s.seriesStore(), ins, atMS)
	return curve, err
}
