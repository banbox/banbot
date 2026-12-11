package pricing

import (
	"errors"
	"math"
	"testing"
)

var d = NewDate

func near(t *testing.T, name string, got, want, tol float64) {
	t.Helper()
	if math.IsNaN(got) || math.Abs(got-want) > tol {
		t.Errorf("%s: got %.10g, want %.10g (tol %g)", name, got, want, tol)
	}
}

// ---- Published references: Microsoft Excel function documentation ----

func TestExcelPublished(t *testing.T) {
	// Microsoft Excel PRICE, example on
	// https://support.microsoft.com/en-us/office/price-function-3ea9deac-8dfa-436f-a7c8-17ea02c21b0a
	// settlement 2008-02-15, maturity 2017-11-15, rate 5.75%, yld 6.5%, redemption 100,
	// frequency 2, basis 0 (30/360) -> $94.63 (published with two decimals).
	b := Bond{Face: 100, Coupon: 0.0575, Freq: 2, Issue: d(2007, 11, 15), Maturity: d(2017, 11, 15), DayCount: Thirty360US}
	near(t, "Excel PRICE", b.CleanFromYield(d(2008, 2, 15), 0.065), 94.63, 0.005)

	// Microsoft Excel YIELD, example on
	// https://support.microsoft.com/en-us/office/yield-function-f5f5ca43-c4bd-434f-8bd2-ed3c9727a4fe
	// settlement 2008-02-15, maturity 2016-11-15, rate 5.75%, pr 95.04287, redemption 100,
	// frequency 2, basis 0 -> 6.5% (published as 0.065).
	b = Bond{Face: 100, Coupon: 0.0575, Freq: 2, Issue: d(2007, 11, 15), Maturity: d(2016, 11, 15), DayCount: Thirty360US}
	y, err := b.YieldFromPrice(d(2008, 2, 15), 95.04287)
	if err != nil {
		t.Fatal(err)
	}
	near(t, "Excel YIELD", y, 0.065, 1e-6)

	// Microsoft Excel DURATION, example on
	// https://support.microsoft.com/en-us/office/duration-function-b254ea57-eadc-4602-a86a-c8e369334038
	// settlement 2018-07-01, maturity 2048-01-01, coupon 8%, yld 9%, frequency 2,
	// basis 1 (actual/actual) -> 10.9191453.
	// The settlement date is a coupon date, so ACT/ACT ICMA and ISDA coincide.
	for _, dc := range []DayCount{ActActICMA, ActActISDA} {
		b = Bond{Face: 100, Coupon: 0.08, Freq: 2, Issue: d(2018, 1, 1), Maturity: d(2048, 1, 1), DayCount: dc}
		near(t, "Excel DURATION "+dc.String(), b.MacaulayDuration(d(2018, 7, 1), 0.09), 10.9191453, 5e-8)
	}

	// Microsoft Excel MDURATION, example on
	// https://support.microsoft.com/en-us/office/mduration-function-b3786a69-4f20-469a-94ad-33e5b90a763c
	// settlement 2008-01-01, maturity 2016-01-01, coupon 8%, yld 9%, frequency 2,
	// basis 1 -> 5.736 (published to three decimals).
	b = Bond{Face: 100, Coupon: 0.08, Freq: 2, Issue: d(2007, 7, 1), Maturity: d(2016, 1, 1), DayCount: ActActICMA}
	near(t, "Excel MDURATION", b.ModifiedDuration(d(2008, 1, 1), 0.09), 5.736, 5e-4)

	// Microsoft Excel COUPDAYBS, example on
	// https://support.microsoft.com/en-us/office/coupdaybs-function-eb9a8dfb-2fb2-4c61-8e5d-690b320cf872
	// settlement 2011-01-25, maturity 2011-11-15, frequency 2, basis 1 -> 71 days
	// from the beginning of the coupon period to settlement.
	b = Bond{Face: 100, Coupon: 0.05, Freq: 2, Issue: d(2010, 5, 15), Maturity: d(2011, 11, 15), DayCount: ActActICMA}
	prev, next, ok := b.Period(d(2011, 1, 25))
	if !ok || d(2011, 1, 25).Sub(prev) != 71 || next != d(2011, 5, 15) {
		t.Errorf("Excel COUPDAYBS: prev %v next %v ok %v", prev, next, ok)
	}

	// Microsoft Excel TBILLYIELD, example on
	// https://support.microsoft.com/en-us/office/tbillyield-function-6d381232-f4b0-4cd5-8e97-45b9c03468ba
	// settlement 2008-03-31, maturity 2008-06-01, pr 98.45 -> 9.14%.
	near(t, "Excel TBILLYIELD", BillYieldFromPrice(d(2008, 3, 31), d(2008, 6, 1), 98.45), 0.0914, 5e-5)

	// Microsoft Excel TBILLEQ, example on
	// https://support.microsoft.com/en-us/office/tbilleq-function-2ab72d90-9b4d-4efe-9fc2-0f81f2c19c8c
	// settlement 2008-03-31, maturity 2008-06-01, discount 9.14% -> 0.09415.
	near(t, "Excel TBILLEQ", BillEquivalentYield(d(2008, 3, 31), d(2008, 6, 1), 0.0914), 0.09415, 5e-6)
}

// ---- Self-consistency (no external source) ----

func TestBillSelfConsistency(t *testing.T) {
	s, m := d(2008, 3, 31), d(2008, 6, 1)
	// The Excel TBILLPRICE example (discount 9% -> 98.45) is consistent with the
	// verified TBILLYIELD input of 98.45; the price formula is 100*(1-d*days/360).
	near(t, "bill price", BillPriceFromDiscount(s, m, 0.09), 100*(1-0.09*62.0/360), 1e-12)
	near(t, "bill price ~98.45", BillPriceFromDiscount(s, m, 0.09), 98.45, 1e-9)
	// Yield from the price round-trips through the discount quote.
	p := BillPriceFromDiscount(s, m, 0.0725)
	near(t, "bill yield", BillYieldFromPrice(s, m, p), (100-p)/p*360/62, 1e-14)
	// Bills longer than 182 days: the quadratic root satisfies a*y^2+b*y+c = 0, and
	// for exactly one year it reduces to the semiannual yield 2*(1/sqrt(P)-1).
	m2 := s.AddDays(300)
	p2 := BillPriceFromDiscount(s, m2, 0.05) / 100
	y := BillEquivalentYield(s, m2, 0.05)
	near(t, "long bill quadratic", (300.0/730-0.25)*y*y+300.0/365*y+(p2-1)/p2, 0, 1e-12)
	m3 := s.AddDays(365)
	p3 := BillPriceFromDiscount(s, m3, 0.05) / 100
	near(t, "one-year bill", BillEquivalentYield(s, m3, 0.05), 2*(1/math.Sqrt(p3)-1), 1e-12)
	// The two branches meet at the 182/183 day boundary within a small gap.
	a := BillEquivalentYield(s, s.AddDays(182), 0.05)
	c := BillEquivalentYield(s, s.AddDays(183), 0.05)
	if math.Abs(a-c) > 2e-4 {
		t.Errorf("TBILLEQ branch discontinuity %v vs %v", a, c)
	}
	// Error paths return NaN.
	for _, v := range []float64{
		BillPriceFromDiscount(m, s, 0.05), BillPriceFromDiscount(s, s, 0.05),
		BillYieldFromPrice(m, s, 99), BillYieldFromPrice(s, m, 0),
		BillEquivalentYield(m, s, 0.05), BillEquivalentYield(s, s.AddDays(400), 0.05),
	} {
		if !math.IsNaN(v) {
			t.Errorf("expected NaN, got %v", v)
		}
	}
}

func TestCouponSchedule(t *testing.T) {
	cases := []struct {
		name string
		b    Bond
		want []Date
	}{
		{"semiannual mid-month", Bond{100, 0.05, 2, d(2024, 1, 10), d(2026, 3, 15), ActActICMA},
			[]Date{d(2024, 3, 15), d(2024, 9, 15), d(2025, 3, 15), d(2025, 9, 15), d(2026, 3, 15)}},
		// End-of-month maturity: every date is a month end.
		{"semiannual eom Feb maturity", Bond{100, 0.05, 2, d(2028, 1, 15), d(2030, 2, 28), ActActICMA},
			[]Date{d(2028, 2, 29), d(2028, 8, 31), d(2029, 2, 28), d(2029, 8, 31), d(2030, 2, 28)}},
		{"semiannual eom Aug maturity", Bond{100, 0.05, 2, d(2028, 1, 15), d(2030, 8, 31), ActActICMA},
			[]Date{d(2028, 2, 29), d(2028, 8, 31), d(2029, 2, 28), d(2029, 8, 31), d(2030, 2, 28), d(2030, 8, 31)}},
		// Day 30 is not a month end in August: clamp in February only, without drift.
		{"semiannual day 30", Bond{100, 0.05, 2, d(2028, 5, 1), d(2030, 8, 30), ActActICMA},
			[]Date{d(2028, 8, 30), d(2029, 2, 28), d(2029, 8, 30), d(2030, 2, 28), d(2030, 8, 30)}},
		{"quarterly", Bond{100, 0.05, 4, d(2024, 1, 1), d(2025, 1, 31), ActActICMA},
			[]Date{d(2024, 1, 31), d(2024, 4, 30), d(2024, 7, 31), d(2024, 10, 31), d(2025, 1, 31)}},
		{"annual leap day maturity", Bond{100, 0.05, 1, d(2020, 6, 1), d(2024, 2, 29), ActActICMA},
			[]Date{d(2021, 2, 28), d(2022, 2, 28), d(2023, 2, 28), d(2024, 2, 29)}},
		{"monthly", Bond{100, 0.05, 12, d(2024, 1, 31), d(2024, 5, 31), Act360},
			[]Date{d(2024, 2, 29), d(2024, 3, 31), d(2024, 4, 30), d(2024, 5, 31)}},
		{"zero coupon", Bond{100, 0, 0, d(2024, 1, 1), d(2027, 1, 1), ActActISDA}, []Date{d(2027, 1, 1)}},
		{"issue on a coupon date is excluded", Bond{100, 0.05, 2, d(2024, 3, 15), d(2025, 3, 15), ActActICMA},
			[]Date{d(2024, 9, 15), d(2025, 3, 15)}},
	}
	for _, c := range cases {
		if err := c.b.Valid(); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		got := c.b.CouponDates()
		if len(got) != len(c.want) {
			t.Errorf("%s: got %v want %v", c.name, got, c.want)
			continue
		}
		for i := range got {
			if got[i] != c.want[i] {
				t.Errorf("%s: got %v want %v", c.name, got, c.want)
				break
			}
		}
	}
}

func TestPeriod(t *testing.T) {
	b := Bond{100, 0.04, 2, d(2024, 3, 1), d(2026, 6, 30), ActActICMA}
	cases := []struct {
		settle     Date
		prev, next Date
		ok         bool
	}{
		{d(2024, 3, 1), d(2023, 12, 31), d(2024, 6, 30), true}, // first period starts before Issue
		{d(2024, 6, 29), d(2023, 12, 31), d(2024, 6, 30), true},
		{d(2024, 6, 30), d(2024, 6, 30), d(2024, 12, 31), true}, // on a coupon date: new period
		{d(2026, 6, 29), d(2025, 12, 31), d(2026, 6, 30), true},
		{d(2026, 6, 30), 0, 0, false},
		{d(2030, 1, 1), 0, 0, false},
	}
	for _, c := range cases {
		p, n, ok := b.Period(c.settle)
		if ok != c.ok || (ok && (p != c.prev || n != c.next)) {
			t.Errorf("Period(%v) = %v %v %v, want %v %v %v", c.settle, p, n, ok, c.prev, c.next, c.ok)
		}
	}
	z := Bond{100, 0, 0, d(2024, 1, 1), d(2025, 1, 1), Act365F}
	if p, n, ok := z.Period(d(2024, 6, 1)); !ok || p != z.Issue || n != z.Maturity {
		t.Error("zero coupon period")
	}
}

func TestAccrued(t *testing.T) {
	// Semiannual ACT/ACT ICMA, 4% coupon on 1000 face: coupon amount 20.
	b := Bond{1000, 0.04, 2, d(2025, 6, 15), d(2030, 6, 15), ActActICMA}
	near(t, "coupon amount", b.CouponAmount(), 20, 1e-12)
	// settle 2027-09-15: period 2027-06-15..2027-12-15 = 183 days, elapsed 92.
	near(t, "icma accrued", b.AccruedInterest(d(2027, 9, 15)), 20*92.0/183, 1e-12)
	near(t, "icma accrued pct", b.AccruedPct(d(2027, 9, 15)), 2*92.0/183, 1e-12)
	// A full coupon period accrues exactly one coupon (the day before the next date
	// is one day short; the next date itself starts a new period at zero).
	near(t, "start of period", b.AccruedInterest(d(2027, 6, 15)), 0, 0)
	near(t, "last day of period", b.AccruedInterest(d(2027, 12, 14)), 20*182.0/183, 1e-12)
	near(t, "after coupon", b.AccruedInterest(d(2027, 12, 15)), 0, 0)
	// For every frequency, the day before each coupon date accrues (n-1)/n of a coupon.
	for _, f := range []int{1, 2, 4, 12} {
		bf := Bond{100, 0.06, f, d(2024, 1, 1), d(2030, 2, 28), ActActICMA}
		dates := bf.CouponDates()
		for i := 1; i < len(dates); i++ {
			n := float64(dates[i].Sub(dates[i-1]))
			near(t, "day before coupon", bf.AccruedInterest(dates[i].AddDays(-1)), bf.CouponAmount()*(n-1)/n, 1e-12)
		}
	}
	// ACT/365F and ACT/360 accrue Face*Coupon*days/basis from the period start.
	b365 := Bond{1000, 0.05, 2, d(2024, 1, 1), d(2027, 3, 15), Act365F}
	near(t, "act365", b365.AccruedInterest(d(2025, 4, 15)), 1000*0.05*31.0/365, 1e-12)
	b360 := b365
	b360.DayCount = Act360
	near(t, "act360", b360.AccruedInterest(d(2025, 4, 15)), 1000*0.05*31.0/360, 1e-12)
	// 30/360 US across a month end: previous coupon 2024-08-31 (eom), settle 2025-01-15.
	b30 := Bond{1000, 0.05, 2, d(2024, 1, 1), d(2027, 2, 28), Thirty360US}
	// grid: 2024-08-31, 2025-02-28; 2024-08-31 -> 2025-01-15 = 360+30*(1-8)+(15-30) = 135 days.
	near(t, "30/360 US", b30.AccruedInterest(d(2025, 1, 15)), 1000*0.05*135.0/360, 1e-12)
	// 30E/360 on the same dates: D1=30 (31 -> 30) -> also 135.
	b30.DayCount = Thirty360E
	near(t, "30E/360", b30.AccruedInterest(d(2025, 1, 15)), 1000*0.05*135.0/360, 1e-12)
	// Leap day accrual in 2024: Act/365F counts Feb 29.
	bl := Bond{100, 0.05, 1, d(2023, 1, 1), d(2030, 1, 1), Act365F}
	near(t, "leap accrual", bl.AccruedInterest(d(2024, 3, 1)), 100*0.05*60.0/365, 1e-12)
	// Edges: before issue, at and after maturity, zero coupon.
	near(t, "before issue", b.AccruedInterest(d(2025, 1, 1)), 0, 0)
	near(t, "at maturity", b.AccruedInterest(b.Maturity), 0, 0)
	near(t, "after maturity", b.AccruedInterest(b.Maturity.AddDays(10)), 0, 0)
	z := Bond{100, 0, 0, d(2024, 1, 1), d(2027, 1, 1), ActActISDA}
	near(t, "zero coupon", z.AccruedInterest(d(2025, 1, 1)), 0, 0)
}

func TestCashflows(t *testing.T) {
	b := Bond{1000, 0.04, 2, d(2024, 1, 1), d(2026, 6, 15), ActActICMA}
	cf := b.Cashflows(d(2025, 1, 10))
	want := []Cashflow{{d(2025, 6, 15), 20}, {d(2025, 12, 15), 20}, {d(2026, 6, 15), 1020}}
	if len(cf) != len(want) {
		t.Fatalf("got %v", cf)
	}
	for i := range want {
		if cf[i] != want[i] {
			t.Errorf("cf[%d] = %v want %v", i, cf[i], want[i])
		}
	}
	if got := b.Cashflows(b.Maturity); len(got) != 0 {
		t.Errorf("at maturity: %v", got)
	}
	z := Bond{100, 0, 0, d(2024, 1, 1), d(2027, 1, 1), ActActISDA}
	if got := z.Cashflows(d(2025, 1, 1)); len(got) != 1 || got[0] != (Cashflow{d(2027, 1, 1), 100}) {
		t.Errorf("zero cashflows %v", got)
	}
}

func TestBondValid(t *testing.T) {
	ok := Bond{100, 0.05, 2, d(2024, 1, 1), d(2030, 1, 1), ActActICMA}
	if err := ok.Valid(); err != nil {
		t.Fatal(err)
	}
	bad := []Bond{
		{0, 0.05, 2, d(2024, 1, 1), d(2030, 1, 1), ActActICMA},
		{100, -0.01, 2, d(2024, 1, 1), d(2030, 1, 1), ActActICMA},
		{100, 0.05, 5, d(2024, 1, 1), d(2030, 1, 1), ActActICMA},
		{100, 0.05, -2, d(2024, 1, 1), d(2030, 1, 1), ActActICMA},
		{100, 0.05, 0, d(2024, 1, 1), d(2030, 1, 1), ActActICMA},
		{100, 0.05, 2, d(2030, 1, 1), d(2030, 1, 1), ActActICMA},
		{100, 0.05, 2, d(2024, 1, 1), d(2030, 1, 1), DayCount(99)},
	}
	for i, b := range bad {
		if b.Valid() == nil {
			t.Errorf("case %d should be invalid", i)
		}
	}
}

func TestPricingErrorPaths(t *testing.T) {
	b := Bond{100, 0.05, 2, d(2024, 1, 1), d(2030, 1, 1), ActActICMA}
	if !math.IsNaN(b.DirtyFromYield(b.Maturity, 0.05)) || !math.IsNaN(b.CleanFromYield(b.Maturity.AddDays(1), 0.05)) {
		t.Error("settle >= maturity should give NaN price")
	}
	if !math.IsNaN(b.MacaulayDuration(b.Maturity, 0.05)) || !math.IsNaN(b.ModifiedDuration(b.Maturity, 0.05)) || !math.IsNaN(b.Convexity(b.Maturity, 0.05)) {
		t.Error("settle >= maturity should give NaN risk")
	}
	if _, err := b.YieldFromPrice(b.Maturity, 100); err == nil {
		t.Error("settle >= maturity")
	}
	for _, p := range []float64{0, -5, math.NaN(), math.Inf(1)} {
		if _, err := b.YieldFromPrice(d(2025, 1, 1), p); !errors.Is(err, ErrPriceOutOfBounds) {
			t.Errorf("price %v: err = %v", p, err)
		}
	}
	// A price above the value at the lowest admissible yield cannot be matched.
	if _, err := b.YieldFromPrice(d(2025, 1, 1), 1e30); !errors.Is(err, ErrPriceOutOfBounds) {
		t.Errorf("huge price err = %v", err)
	}
	bad := Bond{100, 0.05, 7, d(2024, 1, 1), d(2030, 1, 1), ActActICMA}
	if _, err := bad.YieldFromPrice(d(2025, 1, 1), 100); err == nil {
		t.Error("invalid bond")
	}
}

func TestPriceYieldRoundTrips(t *testing.T) {
	bonds := []Bond{
		{100, 0.045, 2, d(2020, 5, 15), d(2030, 5, 15), ActActICMA},
		{100, 0.03, 1, d(2022, 3, 31), d(2032, 3, 31), ActActICMA},
		{100, 0.06, 4, d(2023, 2, 28), d(2028, 2, 29), Act360},
		{100, 0.0275, 2, d(2021, 1, 31), d(2031, 7, 31), Thirty360US},
		{100, 0.05, 2, d(2021, 1, 31), d(2031, 7, 31), Thirty360E},
		{100, 0.05, 12, d(2024, 1, 1), d(2026, 1, 1), Act365F},
		{100, 0, 0, d(2024, 1, 1), d(2030, 1, 1), ActActISDA},     // zero coupon > 1y: compound
		{100, 0, 0, d(2024, 1, 1), d(2025, 1, 1), Act365F},        // zero coupon <= 1y: simple
		{100, 0.04, 2, d(2024, 1, 1), d(2025, 1, 15), ActActICMA}, // settle in the last period below
	}
	settles := []Date{d(2024, 2, 29), d(2024, 7, 1), d(2024, 12, 31), d(2024, 12, 20), d(2025, 1, 14)}
	for bi, b := range bonds {
		for _, s := range settles {
			if !s.Before(b.Maturity) {
				continue
			}
			for _, y := range []float64{-0.01, 0, 0.0001, 0.03, 0.05, 0.15, 0.5} {
				clean := b.CleanFromYield(s, y)
				if !(clean > 0) {
					continue
				}
				got, err := b.YieldFromPrice(s, clean)
				if err != nil {
					t.Errorf("bond %d settle %v y %v: %v", bi, s, y, err)
					continue
				}
				// Compare in price space: yield errors are amplified by tiny durations.
				near(t, "round trip price", b.CleanFromYield(s, got), clean, 1e-9)
				if b.ModifiedDuration(s, y) > 0.5 {
					near(t, "round trip yield", got, y, 1e-9)
				}
			}
		}
	}
}

func TestPriceProperties(t *testing.T) {
	// A par bond (coupon == yield) on a coupon date prices at 100 for any frequency;
	// with a regular schedule and settle on a coupon date w = 1 -> exactly 100.
	for _, f := range []int{1, 2, 4, 12} {
		b := Bond{100, 0.06, f, d(2020, 6, 15), d(2030, 6, 15), ActActICMA}
		near(t, "par bond", b.CleanFromYield(d(2025, 6, 15), 0.06), 100, 1e-10)
		near(t, "par accrued", b.AccruedPct(d(2025, 6, 15)), 0, 0)
	}
	// Dirty price at yield 0 is the sum of all remaining cash flows per 100.
	b := Bond{1000, 0.04, 2, d(2024, 1, 1), d(2027, 6, 15), ActActICMA}
	var sum float64
	for _, c := range b.Cashflows(d(2025, 2, 1)) {
		sum += c.Amount
	}
	near(t, "yield 0", b.DirtyFromYield(d(2025, 2, 1), 0), sum/10, 1e-10)
	// Price falls with yield.
	if !(b.CleanFromYield(d(2025, 2, 1), 0.02) > b.CleanFromYield(d(2025, 2, 1), 0.03)) {
		t.Error("price should decrease with yield")
	}
	// A zero-coupon bond over more than a year with annual compounding.
	z := Bond{100, 0, 0, d(2024, 1, 1), d(2029, 1, 1), Act365F}
	yf := 1827.0 / 365
	near(t, "zero long", z.CleanFromYield(d(2024, 1, 1), 0.04), 100/math.Pow(1.04, yf), 1e-10)
	// ... and simple money-market style within a year.
	z2 := Bond{100, 0, 0, d(2024, 1, 1), d(2024, 12, 31), Act360}
	near(t, "zero short", z2.CleanFromYield(d(2024, 7, 1), 0.04), 100/(1+0.04*183.0/360), 1e-10)
}

func TestDurationConvexityFiniteDifference(t *testing.T) {
	bonds := []Bond{
		{100, 0.045, 2, d(2020, 5, 15), d(2030, 5, 15), ActActICMA},
		{100, 0.03, 1, d(2022, 3, 31), d(2032, 3, 31), Thirty360US},
		{100, 0.04, 4, d(2024, 1, 1), d(2026, 7, 1), Act360},
		{100, 0, 0, d(2024, 1, 1), d(2030, 1, 1), ActActISDA},
		{100, 0.05, 2, d(2024, 1, 1), d(2025, 5, 1), ActActICMA}, // last period: simple interest
	}
	s := d(2024, 11, 20)
	const h = 1e-5
	for i, b := range bonds {
		y := 0.04
		p0 := b.DirtyFromYield(s, y)
		pu, pd := b.DirtyFromYield(s, y+h), b.DirtyFromYield(s, y-h)
		near(t, "modified duration fd", b.ModifiedDuration(s, y), -(pu-pd)/(2*h)/p0, 1e-6)
		near(t, "convexity fd", b.Convexity(s, y), (pu-2*p0+pd)/(h*h)/p0, 1e-3)
		mac := b.MacaulayDuration(s, y)
		if b.Freq > 0 && !(i == 4) {
			near(t, "mod = mac/(1+y/f)", b.ModifiedDuration(s, y), mac/(1+y/float64(b.Freq)), 1e-12)
		}
		if b.Freq == 0 {
			near(t, "zero duration", mac, YearFraction(b.DayCount, s, b.Maturity, 0, 0, 0), 1e-12)
		}
	}
}

func TestYieldFromPriceCleanVsDirty(t *testing.T) {
	// The solver must target dirty = clean + accrued, not the clean price alone.
	b := Bond{100, 0.06, 2, d(2020, 1, 1), d(2030, 1, 1), ActActICMA}
	s := d(2025, 4, 1)
	y, err := b.YieldFromPrice(s, 98.5)
	if err != nil {
		t.Fatal(err)
	}
	near(t, "clean", b.CleanFromYield(s, y), 98.5, 1e-10)
	near(t, "dirty", b.DirtyFromYield(s, y), 98.5+b.AccruedPct(s), 1e-10)
}
