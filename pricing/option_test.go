package pricing

import (
	"errors"
	"math"
	"testing"
)

// ---- Published references ----

func TestHullBSMPublished(t *testing.T) {
	// Hull, Options, Futures, and Other Derivatives, Black-Scholes-Merton chapter example:
	// S0 = 42, K = 40, r = 10%, sigma = 20%, T = 0.5 -> European call 4.76, put 0.81
	// (values also printed in the HP-12C manual, https://www.manualslib.com/manual/257000/Hp-12c.html?page=201).
	// The edition/example number could not be confirmed from the primary text.
	near(t, "Hull call 42/40", BSM(Call, 42, 40, 0.5, 0.10, 0, 0.20), 4.76, 0.005)
	near(t, "Hull put 42/40", BSM(Put, 42, 40, 0.5, 0.10, 0, 0.20), 0.81, 0.005)

	// Hull, Greek Letters chapter: call on a non-dividend stock, S = 49, K = 50, r = 5%,
	// sigma = 20%, T = 20 weeks (0.3846 yr). Published gamma 0.066, theta -4.31 per year,
	// vega 12.1 (lecture notes quoting the example:
	// https://chung-jiwoong.github.io/BUSS386/notes/11_greeks/B386_Lec11_Greeks.pdf and
	// https://rdrr.io/github/grfiv/ustreasuries/f/vignettes/black-scholes-merton.Rmd).
	g := BSMGreeks(Call, 49, 50, 20.0/52, 0.05, 0, 0.20)
	near(t, "Hull gamma", g.Gamma, 0.066, 5e-4)
	near(t, "Hull theta", g.Theta, -4.31, 5e-3)
	near(t, "Hull vega", g.Vega, 12.1, 0.05)
}

// ---- Self-consistency (no external source) ----

func TestBSMGrid(t *testing.T) {
	// Put-call parity: C - P = S e^{-qT} - K e^{-rT}; Black-76: C - P = e^{-rT} (F - K).
	for _, s := range []float64{40, 100, 180} {
		for _, k := range []float64{50, 100, 150} {
			for _, T := range []float64{0.01, 0.5, 3} {
				for _, sig := range []float64{0.05, 0.3, 1.2} {
					r, q := 0.03, 0.015
					c, p := BSM(Call, s, k, T, r, q, sig), BSM(Put, s, k, T, r, q, sig)
					near(t, "parity BSM", c-p, s*math.Exp(-q*T)-k*math.Exp(-r*T), 1e-9)
					c, p = Black76(Call, s, k, T, r, sig), Black76(Put, s, k, T, r, sig)
					near(t, "parity B76", c-p, math.Exp(-r*T)*(s-k), 1e-9)
					if BSM(Call, s, k, T, r, q, sig) < math.Max(s*math.Exp(-q*T)-k*math.Exp(-r*T), 0)-1e-12 {
						t.Error("call below intrinsic")
					}
				}
			}
		}
	}
	// Black-76 equals BSM with q = r and S = F.
	near(t, "B76 vs BSM", Black76(Call, 95, 100, 0.7, 0.04, 0.25), BSM(Call, 95, 100, 0.7, 0.04, 0.04, 0.25), 1e-12)
	// Merton dividend yield lowers calls and raises puts.
	if !(BSM(Call, 100, 100, 1, 0.03, 0.02, 0.2) < BSM(Call, 100, 100, 1, 0.03, 0, 0.2)) ||
		!(BSM(Put, 100, 100, 1, 0.03, 0.02, 0.2) > BSM(Put, 100, 100, 1, 0.03, 0, 0.2)) {
		t.Error("dividend yield direction")
	}
}

func TestDegenerateNoNaN(t *testing.T) {
	// T <= 0: intrinsic. sigma <= 0: deterministic forward-intrinsic limit.
	near(t, "expired call", BSM(Call, 105, 100, 0, 0.05, 0.01, 0.2), 5, 0)
	near(t, "expired put otm", BSM(Put, 105, 100, -1, 0.05, 0.01, 0.2), 0, 0)
	near(t, "expired b76", Black76(Put, 90, 100, 0, 0.05, 0.2), 10, 0)
	near(t, "zero vol call", BSM(Call, 100, 90, 1, 0.05, 0.02, 0), 100*math.Exp(-0.02)-90*math.Exp(-0.05), 1e-12)
	near(t, "zero vol put otm", BSM(Put, 100, 90, 1, 0.05, 0.02, 0), 0, 0)
	near(t, "zero vol b76", Black76(Call, 100, 90, 1, 0.05, 0), math.Exp(-0.05)*10, 1e-12)
	near(t, "negative vol", BSM(Call, 100, 90, 1, 0.05, 0, -0.1), 100-90*math.Exp(-0.05), 1e-12)
	near(t, "zero spot", BSM(Put, 0, 90, 1, 0.05, 0, 0.2), 90*math.Exp(-0.05), 1e-12)
	// The limits are the true limits of the formula.
	near(t, "small vol", BSM(Call, 100, 90, 1, 0.05, 0, 1e-6), BSM(Call, 100, 90, 1, 0.05, 0, 0), 1e-8)
	near(t, "small T", BSM(Call, 100, 90, 1e-9, 0.05, 0, 0.2), 10, 1e-6)
	for _, g := range []Greeks{
		BSMGreeks(Call, 100, 90, 0, 0.05, 0, 0.2), BSMGreeks(Put, 100, 90, 1, 0.05, 0, 0),
		Black76Greeks(Call, 100, 90, 0, 0.05, 0.2), Black76Greeks(Put, 100, 110, 1, 0.05, 0),
		BSMGreeks(Call, 0, 90, 1, 0.05, 0, 0.2),
	} {
		for _, v := range []float64{g.Delta, g.Gamma, g.Vega, g.Theta, g.Rho} {
			if math.IsNaN(v) || math.IsInf(v, 0) {
				t.Errorf("non-finite greek in %+v", g)
			}
		}
	}
	if g := BSMGreeks(Call, 100, 90, 0, 0, 0, 0.2); g.Delta != 1 {
		t.Errorf("expired ITM call delta %v", g.Delta)
	}
	if g := BSMGreeks(Put, 100, 90, 1, 0.05, 0, 0); g.Delta != 0 {
		t.Errorf("zero-vol OTM put delta %v", g.Delta)
	}
	if Intrinsic(Call, 105, 100) != 5 || Intrinsic(Put, 105, 100) != 0 || Intrinsic(Put, 95, 100) != 5 {
		t.Error("Intrinsic")
	}
}

func TestGreeksFiniteDifference(t *testing.T) {
	type pf func(s, k, T, r, q, sig float64) float64
	for _, kind := range []OptionKind{Call, Put} {
		for _, c := range []struct{ s, k, T, r, q, sig float64 }{
			{49, 50, 20.0 / 52, 0.05, 0, 0.2}, {100, 90, 1.5, 0.03, 0.02, 0.35}, {80, 100, 0.2, 0.01, 0.04, 0.6},
		} {
			f := func(s, k, T, r, q, sig float64) float64 { return BSM(kind, s, k, T, r, q, sig) }
			fd := func(p pf, i int, h float64) float64 {
				a := [6]float64{c.s, c.k, c.T, c.r, c.q, c.sig}
				b := a
				a[i] += h
				b[i] -= h
				return (p(a[0], a[1], a[2], a[3], a[4], a[5]) - p(b[0], b[1], b[2], b[3], b[4], b[5])) / (2 * h)
			}
			g := BSMGreeks(kind, c.s, c.k, c.T, c.r, c.q, c.sig)
			near(t, "delta", g.Delta, fd(f, 0, 1e-4), 1e-7)
			near(t, "vega", g.Vega, fd(f, 5, 1e-6), 1e-5)
			near(t, "rho", g.Rho, fd(f, 3, 1e-6), 1e-5)
			near(t, "theta", g.Theta, -fd(f, 2, 1e-6), 1e-5)
			// gamma: second difference of price.
			h := 1e-3
			gam := (f(c.s+h, c.k, c.T, c.r, c.q, c.sig) - 2*f(c.s, c.k, c.T, c.r, c.q, c.sig) + f(c.s-h, c.k, c.T, c.r, c.q, c.sig)) / (h * h)
			near(t, "gamma", g.Gamma, gam, 1e-5)
			near(t, "theta per day", g.ThetaPerDay(), g.Theta/365, 1e-15)

			f76 := func(s, k, T, r, _, sig float64) float64 { return Black76(kind, s, k, T, r, sig) }
			g = Black76Greeks(kind, c.s, c.k, c.T, c.r, c.sig)
			near(t, "b76 delta", g.Delta, fd(f76, 0, 1e-4), 1e-7)
			near(t, "b76 vega", g.Vega, fd(f76, 5, 1e-6), 1e-5)
			near(t, "b76 rho", g.Rho, fd(f76, 3, 1e-6), 1e-5) // r in discount only (F fixed)
			near(t, "b76 rho = -T*price", g.Rho, -c.T*Black76(kind, c.s, c.k, c.T, c.r, c.sig), 1e-12)
			near(t, "b76 theta", g.Theta, -fd(f76, 2, 1e-6), 1e-5)
			gam = (f76(c.s+h, c.k, c.T, c.r, 0, c.sig) - 2*f76(c.s, c.k, c.T, c.r, 0, c.sig) + f76(c.s-h, c.k, c.T, c.r, 0, c.sig)) / (h * h)
			near(t, "b76 gamma", g.Gamma, gam, 1e-5)
		}
	}
	// Call/put greek relations.
	gc, gp := BSMGreeks(Call, 100, 95, 0.8, 0.03, 0.01, 0.3), BSMGreeks(Put, 100, 95, 0.8, 0.03, 0.01, 0.3)
	near(t, "delta parity", gc.Delta-gp.Delta, math.Exp(-0.01*0.8), 1e-12)
	near(t, "gamma equal", gc.Gamma, gp.Gamma, 1e-14)
	near(t, "vega equal", gc.Vega, gp.Vega, 1e-12)
}

func TestImpliedVolRoundTrip(t *testing.T) {
	const T = 0.25
	r, q := 0.03, 0.01
	n := 0
	for _, kind := range []OptionKind{Call, Put} {
		for _, sig := range []float64{0.01, 0.05, 0.2, 0.5, 1, 2, 5} {
			for _, k := range []float64{20, 50, 80, 95, 100, 105, 125, 200, 400} {
				for _, tt := range []float64{T, 2, 0.02} {
					s := 100.0
					p := BSM(kind, s, k, tt, r, q, sig)
					// Skip points where the price carries no information about sigma at
					// double precision (vega * 1e-8 below the price rounding error).
					if BSMGreeks(kind, s, k, tt, r, q, sig).Vega < 1e-4 {
						continue
					}
					got, err := ImpliedVolBSM(kind, p, s, k, tt, r, q)
					if err != nil {
						t.Errorf("BSM %v sig %v K %v T %v: %v", kind, sig, k, tt, err)
						continue
					}
					n++
					if math.Abs(got-sig) > 1e-8 {
						t.Errorf("BSM %v sig %v K %v T %v: got %v", kind, sig, k, tt, got)
					}
					fwd := 98.0
					p = Black76(kind, fwd, k, tt, r, sig)
					if Black76Greeks(kind, fwd, k, tt, r, sig).Vega < 1e-4 {
						continue
					}
					got, err = ImpliedVolBlack76(kind, p, fwd, k, tt, r)
					if err != nil || math.Abs(got-sig) > 1e-8 {
						t.Errorf("B76 %v sig %v K %v T %v: got %v err %v", kind, sig, k, tt, got, err)
					}
				}
			}
		}
	}
	if n < 200 {
		t.Errorf("grid too sparse: %d points", n)
	}
	// Deep OTM with a tiny vega still solves (price ~1e-8).
	p := BSM(Call, 100, 200, 0.25, 0.03, 0, 0.2)
	if p <= 0 || p > 1e-3 {
		t.Fatalf("setup price %v", p)
	}
	got, err := ImpliedVolBSM(Call, p, 100, 200, 0.25, 0.03, 0)
	if err != nil || math.Abs(got-0.2) > 1e-6 {
		t.Errorf("deep OTM implied vol %v %v", got, err)
	}
}

func TestImpliedVolErrors(t *testing.T) {
	// Expired.
	if _, err := ImpliedVolBSM(Call, 1, 100, 100, 0, 0.03, 0); !errors.Is(err, ErrExpired) {
		t.Errorf("T=0: %v", err)
	}
	if _, err := ImpliedVolBlack76(Put, 1, 100, 100, -1, 0.03); !errors.Is(err, ErrExpired) {
		t.Errorf("T<0: %v", err)
	}
	// Below discounted intrinsic / forward value, at the bound, above the upper bound.
	s, k, T, r, q := 100.0, 90.0, 1.0, 0.05, 0.0
	lower := s*math.Exp(-q*T) - k*math.Exp(-r*T)
	for _, bad := range []float64{lower - 0.5, lower, 0, -1, s*math.Exp(-q*T) + 1, s * math.Exp(-q*T), math.NaN(), math.Inf(1)} {
		if _, err := ImpliedVolBSM(Call, bad, s, k, T, r, q); !errors.Is(err, ErrPriceOutOfBounds) {
			t.Errorf("call price %v: err = %v", bad, err)
		}
	}
	// Put upper bound is K e^{-rT}.
	if _, err := ImpliedVolBSM(Put, k*math.Exp(-r*T)+0.1, s, k, T, r, q); !errors.Is(err, ErrPriceOutOfBounds) {
		t.Errorf("put above upper bound: %v", err)
	}
	if _, err := ImpliedVolBlack76(Call, 0.5, 100, 110, 1, 0.03); err != nil {
		t.Errorf("valid B76 price rejected: %v", err)
	}
	if _, err := ImpliedVolBlack76(Call, 200, 100, 110, 1, 0.03); !errors.Is(err, ErrPriceOutOfBounds) {
		t.Errorf("B76 above bound: %v", err)
	}
	if _, err := ImpliedVolBSM(Call, 1, -1, 100, 1, 0.03, 0); !errors.Is(err, ErrPriceOutOfBounds) {
		t.Errorf("negative spot: %v", err)
	}
}
