package pricing

import (
	"errors"
	"fmt"
	"math"
)

// Bond describes a plain fixed-rate (or zero-coupon) bond with a regular
// coupon schedule generated backward from Maturity.
type Bond struct {
	// Face is the face amount; it only scales AccruedInterest, CouponAmount and
	// Cashflows. Prices (clean, dirty, accrued percent) are always per 100.
	Face float64
	// Coupon is the annual coupon rate as a decimal (0.045 = 4.5%).
	Coupon float64
	// Freq is the number of coupons per year (1, 2, 3, 4, 6 or 12); 0 means zero coupon.
	Freq int
	// Issue is the issue date. Coupon dates on or before Issue are not paid.
	Issue Date
	// Maturity is the redemption date and the last coupon date.
	Maturity Date
	// DayCount is the accrual and discounting day-count convention.
	DayCount DayCount
}

// Cashflow is a dated payment.
type Cashflow struct {
	Date   Date
	Amount float64
}

// Valid checks the bond definition.
func (b Bond) Valid() error {
	switch {
	case !(b.Face > 0) || math.IsInf(b.Face, 0):
		return fmt.Errorf("pricing: face must be positive, got %v", b.Face)
	case !(b.Coupon >= 0) || math.IsInf(b.Coupon, 0):
		return fmt.Errorf("pricing: coupon must be >= 0, got %v", b.Coupon)
	case b.Freq != 0 && (b.Freq < 0 || 12%b.Freq != 0):
		return fmt.Errorf("pricing: freq must be 0 or divide 12, got %d", b.Freq)
	case b.Freq == 0 && b.Coupon != 0:
		return errors.New("pricing: zero-coupon bond (freq 0) must have coupon 0")
	case !b.Maturity.After(b.Issue):
		return fmt.Errorf("pricing: maturity %s must be after issue %s", b.Maturity, b.Issue)
	case !b.DayCount.valid():
		return fmt.Errorf("pricing: invalid day count %d", b.DayCount)
	}
	return nil
}

func (b Bond) stepMonths() int {
	if b.Freq <= 0 || 12%b.Freq != 0 {
		return 0
	}
	return 12 / b.Freq
}

// gridDate returns the k-th nominal coupon date counted backward from
// Maturity (k = 0 is Maturity). If Maturity is the last day of a month, every
// date is the last day of its month (end-of-month rule); otherwise the
// maturity day-of-month is kept and clamped to the month end where needed.
// Dates are computed from Maturity directly so clamping never drifts.
func (b Bond) gridDate(k int) Date {
	d := b.Maturity.AddMonths(-k * b.stepMonths())
	if b.Maturity.isMonthEnd() {
		y, m, _ := d.YMD()
		return NewDate(y, m, daysInMonth(y, m))
	}
	return d
}

// CouponDates returns every coupon date strictly after Issue up to and
// including Maturity, ascending. The schedule is generated backward from
// Maturity in steps of 12/Freq months with the end-of-month rule described at
// gridDate. A zero-coupon bond returns just [Maturity]. The schedule is always
// regular: a stub first period is not modelled. It returns nil for an invalid Freq.
func (b Bond) CouponDates() []Date {
	if b.Freq == 0 {
		return []Date{b.Maturity}
	}
	if b.stepMonths() == 0 {
		return nil
	}
	var rev []Date
	for k := 0; ; k++ {
		d := b.gridDate(k)
		if !d.After(b.Issue) {
			break
		}
		rev = append(rev, d)
	}
	out := make([]Date, len(rev))
	for i, d := range rev {
		out[len(rev)-1-i] = d
	}
	return out
}

// periodK finds k >= 1 such that gridDate(k) <= settle < gridDate(k-1).
func (b Bond) periodK(settle Date) (int, bool) {
	step := b.stepMonths()
	if step == 0 || !settle.Before(b.Maturity) {
		return 0, false
	}
	my, mm, _ := b.Maturity.YMD()
	sy, sm, _ := settle.YMD()
	k := ((my-sy)*12 + int(mm) - int(sm)) / step
	k = max(k-1, 1)
	for b.gridDate(k).After(settle) {
		k++
	}
	for k > 1 && !b.gridDate(k-1).After(settle) {
		k--
	}
	return k, true
}

// Period returns the coupon period [prev, next) containing settle. For the
// first period prev is the nominal period start, which may be before Issue.
// ok is false when settle >= Maturity or Freq is invalid. A zero-coupon bond
// has the single period [Issue, Maturity).
func (b Bond) Period(settle Date) (prev, next Date, ok bool) {
	if b.Freq == 0 {
		if !settle.Before(b.Maturity) {
			return 0, 0, false
		}
		return b.Issue, b.Maturity, true
	}
	k, ok := b.periodK(settle)
	if !ok {
		return 0, 0, false
	}
	return b.gridDate(k), b.gridDate(k - 1), true
}

// CouponAmount is the cash coupon per period, Face*Coupon/Freq (0 for a zero-coupon bond).
func (b Bond) CouponAmount() float64 {
	if b.Freq <= 0 {
		return 0
	}
	return b.Face * b.Coupon / float64(b.Freq)
}

// AccruedInterest returns the accrued interest in currency at settle, for
// the bond's Face. Accrual runs from the nominal start of the current coupon
// period (a first coupon is always a full coupon):
//
//	ActActICMA:  CouponAmount * days(prev,settle) / days(prev,next)
//	other:       Face * Coupon * YearFraction(prev, settle)
//
// It is 0 before Issue, at or after Maturity, and for zero-coupon bonds.
func (b Bond) AccruedInterest(settle Date) float64 {
	if b.Freq <= 0 || settle.Before(b.Issue) {
		return 0
	}
	prev, next, ok := b.Period(settle)
	if !ok {
		return 0
	}
	if b.DayCount == ActActICMA {
		return b.CouponAmount() * float64(settle.Sub(prev)) / float64(next.Sub(prev))
	}
	return b.Face * b.Coupon * YearFraction(b.DayCount, prev, settle, prev, next, b.Freq)
}

// AccruedPct is the accrued interest per 100 of face.
func (b Bond) AccruedPct(settle Date) float64 {
	return b.AccruedInterest(settle) / b.Face * 100
}

// Cashflows returns the future payments after settle (per Face): one entry
// per remaining coupon date, with the redemption (Face) merged into the
// amount of the final entry. A zero-coupon bond returns one entry
// [Maturity, Face]. It is empty when settle >= Maturity.
func (b Bond) Cashflows(settle Date) []Cashflow {
	if !settle.Before(b.Maturity) {
		return nil
	}
	if b.Freq == 0 {
		return []Cashflow{{b.Maturity, b.Face}}
	}
	k, ok := b.periodK(settle)
	if !ok {
		return nil
	}
	out := make([]Cashflow, 0, k)
	for j := k - 1; j >= 0; j-- {
		out = append(out, Cashflow{b.gridDate(j), b.CouponAmount()})
	}
	out[len(out)-1].Amount += b.Face
	return out
}

// pvModel is the discounting model behind the yield functions: price(y) =
// sum cf[j] * disc(y, tau[j]) per 100 of face. tau is in coupon periods
// (years when f = 1); a period is 1/f years.
type pvModel struct {
	cf, tau []float64
	f       float64
	simple  bool // true: disc = 1/(1+y*tau/f); false: (1+y/f)^-tau
}

func (m *pvModel) base(y float64) float64 { return 1 + y/m.f }

// price returns the dirty price per 100.
func (m *pvModel) price(y float64) float64 {
	var p float64
	for j, c := range m.cf {
		if m.simple {
			p += c / (1 + y*m.tau[j]/m.f)
		} else {
			p += c * math.Pow(m.base(y), -m.tau[j])
		}
	}
	return p
}

// derivs returns price, dP/dy and d2P/dy2.
func (m *pvModel) derivs(y float64) (p, d1, d2 float64) {
	for j, c := range m.cf {
		t := m.tau[j]
		if m.simple {
			a := t / m.f
			disc := 1 / (1 + y*a)
			p += c * disc
			d1 -= c * a * disc * disc
			d2 += 2 * c * a * a * disc * disc * disc
		} else {
			b := m.base(y)
			disc := math.Pow(b, -t)
			p += c * disc
			d1 -= c * t / m.f * disc / b
			d2 += c * t * (t + 1) / (m.f * m.f) * disc / (b * b)
		}
	}
	return
}

// macaulay returns the PV-weighted average time of the cash flows in years.
func (m *pvModel) macaulay(y float64) float64 {
	var p, w float64
	for j, c := range m.cf {
		var pv float64
		if m.simple {
			pv = c / (1 + y*m.tau[j]/m.f)
		} else {
			pv = c * math.Pow(m.base(y), -m.tau[j])
		}
		p += pv
		w += pv * m.tau[j] / m.f
	}
	return w / p
}

// model builds the discounting model for settle. See DirtyFromYield for the
// conventions.
func (b Bond) model(settle Date) (*pvModel, error) {
	if err := b.Valid(); err != nil {
		return nil, err
	}
	if !settle.Before(b.Maturity) {
		return nil, fmt.Errorf("pricing: settle %s is not before maturity %s", settle, b.Maturity)
	}
	if b.Freq == 0 {
		t := YearFraction(b.DayCount, settle, b.Maturity, 0, 0, 0)
		return &pvModel{cf: []float64{100}, tau: []float64{t}, f: 1, simple: t <= 1}, nil
	}
	k, _ := b.periodK(settle)
	prev, next := b.gridDate(k), b.gridDate(k-1)
	f := float64(b.Freq)
	var e float64 // length of a full period in the day-count's own units
	switch b.DayCount {
	case ActActICMA, ActActISDA:
		e = float64(next.Sub(prev))
	case Act365F:
		e = 365 / f
	default: // Act360 and the 30/360 family
		e = 360 / f
	}
	w := float64(DaysBetween(b.DayCount, settle, next)) / e
	cpn := 100 * b.Coupon / f
	m := &pvModel{f: f, cf: make([]float64, k), tau: make([]float64, k)}
	for j := 0; j < k; j++ {
		m.cf[j] = cpn
		m.tau[j] = w + float64(j)
	}
	m.cf[k-1] += 100
	m.simple = k == 1
	return m, nil
}

// DirtyFromYield returns the dirty (full) price per 100 of face for an annual
// yield compounded Freq times per year (street convention, the same as Excel
// PRICE with the matching basis):
//
//   - w = days(settle, next coupon) / E, where days uses the bond's day count
//     and E is the period length: actual days in the period for ActActICMA and
//     ActActISDA, 365/Freq for Act365F, 360/Freq for Act360 and 30/360.
//   - Cash flows are discounted at exponents w, w+1, ... in periods:
//     dirty = sum cf_j / (1+y/Freq)^(w+j); the last cash flow includes 100.
//   - When settle lies in the last coupon period, simple interest is used as
//     in Excel: dirty = (100 + coupon) / (1 + w*y/Freq).
//   - Zero coupon (Freq 0): with t = YearFraction(settle, Maturity), simple
//     money-market style 100/(1+y*t) if t <= 1 year, otherwise annual
//     compounding 100/(1+y)^t.
//
// It returns NaN for an invalid bond or settle >= Maturity.
func (b Bond) DirtyFromYield(settle Date, yield float64) float64 {
	m, err := b.model(settle)
	if err != nil {
		return math.NaN()
	}
	return m.price(yield)
}

// CleanFromYield returns the clean price per 100: dirty minus AccruedPct.
func (b Bond) CleanFromYield(settle Date, yield float64) float64 {
	return b.DirtyFromYield(settle, yield) - b.AccruedPct(settle)
}

// ErrPriceOutOfBounds is returned when a price cannot be produced by any
// admissible yield or volatility.
var ErrPriceOutOfBounds = errors.New("pricing: price out of bounds")

// ErrNoConvergence is returned when a solver fails to converge.
var ErrNoConvergence = errors.New("pricing: solver did not converge")

// YieldFromPrice solves for the yield that reproduces the clean price under
// the DirtyFromYield convention. It uses a safeguarded Newton iteration on a
// bracket (bisection whenever Newton leaves the bracket) and stops when the
// price error is below 1e-13 per 100 (relative for prices above 1). It rejects
// non-positive or non-finite prices and settle >= Maturity.
func (b Bond) YieldFromPrice(settle Date, clean float64) (float64, error) {
	if !(clean > 0) || math.IsInf(clean, 0) {
		return 0, fmt.Errorf("%w: clean price %v must be positive and finite", ErrPriceOutOfBounds, clean)
	}
	m, err := b.model(settle)
	if err != nil {
		return 0, err
	}
	target := clean + b.AccruedPct(settle)
	lo, hi := -0.99*m.f, 1.0
	if m.price(lo) < target {
		return 0, fmt.Errorf("%w: price %v needs a yield below %v", ErrPriceOutOfBounds, clean, lo)
	}
	for m.price(hi) > target {
		hi *= 2
		if hi > 1e6 {
			return 0, fmt.Errorf("%w: price %v too low", ErrPriceOutOfBounds, clean)
		}
	}
	// price is decreasing in y: price(lo) >= target >= price(hi)
	y := 0.5 * (lo + hi)
	if 0.05 > lo && 0.05 < hi {
		y = 0.05
	}
	tol := 1e-13 * math.Max(1, target)
	for i := 0; i < 200; i++ {
		p, d1, _ := m.derivs(y)
		diff := p - target
		if math.Abs(diff) <= tol {
			return y, nil
		}
		if diff > 0 {
			lo = y
		} else {
			hi = y
		}
		ny := y - diff/d1
		if !(d1 < 0) || !(ny > lo && ny < hi) {
			ny = 0.5 * (lo + hi)
		}
		if math.Abs(ny-y) < 1e-16*math.Max(1, math.Abs(y)) {
			return ny, nil
		}
		y = ny
	}
	return y, ErrNoConvergence
}

// MacaulayDuration is the present-value weighted average time of the cash
// flows in years, under the DirtyFromYield convention. NaN on invalid input.
func (b Bond) MacaulayDuration(settle Date, yield float64) float64 {
	m, err := b.model(settle)
	if err != nil {
		return math.NaN()
	}
	return m.macaulay(yield)
}

// ModifiedDuration is -dP/dy / P (dirty price), equal to
// MacaulayDuration/(1+yield/Freq) for the compounded convention (and to
// Excel MDURATION). In the simple-interest regimes (last coupon period,
// short zero coupon) it is the exact derivative of that formula.
func (b Bond) ModifiedDuration(settle Date, yield float64) float64 {
	m, err := b.model(settle)
	if err != nil {
		return math.NaN()
	}
	p, d1, _ := m.derivs(yield)
	return -d1 / p
}

// Convexity is the second derivative of the dirty price with respect to the
// yield divided by the dirty price (years^2).
func (b Bond) Convexity(settle Date, yield float64) float64 {
	m, err := b.model(settle)
	if err != nil {
		return math.NaN()
	}
	p, _, d2 := m.derivs(yield)
	return d2 / p
}

// BillPriceFromDiscount returns the price per 100 of a discount instrument
// (T-bill) quoted at discountRate on an ACT/360 basis:
// 100 * (1 - d * days/360). It returns NaN unless settle < maturity.
func BillPriceFromDiscount(settle, maturity Date, discountRate float64) float64 {
	if !settle.Before(maturity) {
		return math.NaN()
	}
	return 100 * (1 - discountRate*float64(maturity.Sub(settle))/360)
}

// BillYieldFromPrice is Excel TBILLYIELD: (100-price)/price * 360/days, a
// money-market (ACT/360) yield. NaN unless settle < maturity and price > 0.
func BillYieldFromPrice(settle, maturity Date, price float64) float64 {
	if !settle.Before(maturity) || !(price > 0) {
		return math.NaN()
	}
	return (100 - price) / price * 360 / float64(maturity.Sub(settle))
}

// BillEquivalentYield is Excel TBILLEQ: the bond-equivalent yield of a bill
// quoted at discountRate. For days <= 182, 365*d/(360 - d*days). For longer
// bills the semiannual-compounding quadratic is solved: with P = 1 - d*days/360,
// a = days/730 - 0.25, b = days/365, c = (P-1)/P, y = (-b + sqrt(b^2-4ac))/(2a).
// NaN unless settle < maturity <= settle + 365 days.
func BillEquivalentYield(settle, maturity Date, discountRate float64) float64 {
	n := float64(maturity.Sub(settle))
	if !settle.Before(maturity) || n > 365 {
		return math.NaN()
	}
	if n <= 182 {
		return 365 * discountRate / (360 - discountRate*n)
	}
	p := 1 - discountRate*n/360
	a := n/730 - 0.25
	bb := n / 365
	c := (p - 1) / p
	return (-bb + math.Sqrt(bb*bb-4*a*c)) / (2 * a)
}
