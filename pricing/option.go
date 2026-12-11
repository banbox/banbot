package pricing

import (
	"errors"
	"fmt"
	"math"
)

// OptionKind distinguishes calls from puts.
type OptionKind int8

const (
	// Call is a right to buy.
	Call OptionKind = 1
	// Put is a right to sell.
	Put OptionKind = -1
)

// ErrExpired is returned by implied-volatility solvers when T <= 0.
var ErrExpired = errors.New("pricing: option expired (T <= 0)")

// Greeks are Black-Scholes sensitivities with these scalings:
//
//	Delta: dV/dS (or dV/dF for Black-76), per 1.00 of underlying price
//	Gamma: d2V/dS2, per 1.00 of underlying price
//	Vega:  dV/dsigma per 1.00 (100 vol points); divide by 100 for one vol point
//	Theta: -dV/dT per YEAR (calendar-day theta = Theta/365, see ThetaPerDay)
//	Rho:   dV/dr per 1.00 (100 percentage points); divide by 100 for one point
type Greeks struct {
	Delta, Gamma, Vega, Theta, Rho float64
}

// ThetaPerDay returns Theta per calendar day (Theta/365).
func (g Greeks) ThetaPerDay() float64 { return g.Theta / 365 }

func normCDF(x float64) float64 { return 0.5 * math.Erfc(-x/math.Sqrt2) }

func normPDF(x float64) float64 { return math.Exp(-0.5*x*x) / math.Sqrt(2*math.Pi) }

// Intrinsic returns max(kind*(underlying-strike), 0).
func Intrinsic(kind OptionKind, underlying, strike float64) float64 {
	return math.Max(float64(kind)*(underlying-strike), 0)
}

// black prices with the forward fwd and discount factor df (undiscounted
// Black formula times df). The degenerate cases T <= 0, sigma <= 0 or
// non-positive fwd/strike return df * intrinsic(fwd, strike), which is the
// exact limit and never NaN.
func black(kind OptionKind, fwd, k, t, df, sigma float64) float64 {
	if t <= 0 || sigma <= 0 || fwd <= 0 || k <= 0 {
		return df * Intrinsic(kind, fwd, k)
	}
	sd := sigma * math.Sqrt(t)
	d1 := (math.Log(fwd/k) + 0.5*sd*sd) / sd
	d2 := d1 - sd
	w := float64(kind)
	return df * w * (fwd*normCDF(w*d1) - k*normCDF(w*d2))
}

// BSM prices a European option with the Black-Scholes-Merton formula for spot
// S, strike K, time to expiry T (years), continuously compounded rate r,
// continuous dividend (or foreign-rate) yield q and annualised volatility
// sigma. For T <= 0 the result is the intrinsic value; for sigma <= 0 (or
// non-positive S or K) it is the deterministic limit
// max(w*(S*e^{-qT} - K*e^{-rT}), 0), so the result is never NaN.
func BSM(kind OptionKind, S, K, T, r, q, sigma float64) float64 {
	if T <= 0 {
		return Intrinsic(kind, S, K)
	}
	return black(kind, S*math.Exp((r-q)*T), K, T, math.Exp(-r*T), sigma)
}

// Black76 prices a European option on a futures or forward price F with
// discounting e^{-rT}: e^{-rT} * (w*F*N(w*d1) - w*K*N(w*d2)). Degenerate
// inputs follow the BSM rules with the discounted intrinsic value.
func Black76(kind OptionKind, F, K, T, r, sigma float64) float64 {
	if T <= 0 {
		return Intrinsic(kind, F, K)
	}
	return black(kind, F, K, T, math.Exp(-r*T), sigma)
}

// bsmGreeksCore returns Greeks for spot or futures price s with carry
// yield q; shared by BSM (spot) and Black-76 (s = F, q = r).
func bsmGreeksCore(kind OptionKind, s, k, t, r, q, sigma float64) Greeks {
	w := float64(kind)
	df := math.Exp(-r * t)
	dq := math.Exp(-q * t)
	if t <= 0 {
		g := Greeks{}
		if Intrinsic(kind, s, k) > 0 {
			g.Delta = w
		}
		return g
	}
	if sigma <= 0 || s <= 0 || k <= 0 {
		// Deterministic limit V = max(w*(s*dq - k*df), 0).
		g := Greeks{}
		if w*(s*dq-k*df) > 0 {
			g.Delta = w * dq
			g.Theta = w * (q*s*dq - r*k*df)
			g.Rho = w * k * t * df
		}
		return g
	}
	sqt := math.Sqrt(t)
	d1 := (math.Log(s/k) + (r-q+0.5*sigma*sigma)*t) / (sigma * sqt)
	d2 := d1 - sigma*sqt
	pdf := normPDF(d1)
	return Greeks{
		Delta: w * dq * normCDF(w*d1),
		Gamma: dq * pdf / (s * sigma * sqt),
		Vega:  s * dq * pdf * sqt,
		Theta: -s*dq*pdf*sigma/(2*sqt) - w*r*k*df*normCDF(w*d2) + w*q*s*dq*normCDF(w*d1),
		Rho:   w * k * t * df * normCDF(w*d2),
	}
}

// BSMGreeks returns the BSM sensitivities (scaling documented at Greeks).
// Theta is the derivative with respect to calendar time at fixed S. Degenerate
// inputs (T <= 0, sigma <= 0) return the limiting values: step delta, zero
// gamma and vega.
func BSMGreeks(kind OptionKind, S, K, T, r, q, sigma float64) Greeks {
	return bsmGreeksCore(kind, S, K, T, r, q, sigma)
}

// Black76Greeks returns the Black-76 sensitivities. Delta, Gamma and Vega are
// with respect to the futures price F; Theta is -dV/dT at fixed F; Rho is
// the derivative at fixed F, which is -T * price.
func Black76Greeks(kind OptionKind, F, K, T, r, sigma float64) Greeks {
	g := bsmGreeksCore(kind, F, K, T, r, r, sigma)
	g.Rho = -T * Black76(kind, F, K, T, r, sigma)
	if T <= 0 {
		g.Rho = 0
	}
	return g
}

// impliedVol solves black(kind, fwd, k, t, df, sigma) = price for sigma.
// lower and upper are the no-arbitrage price bounds, computed by the caller
// from the spot (so they are exact, not re-derived from the rounded forward).
func impliedVol(kind OptionKind, price, fwd, k, t, df, lower, upper float64) (float64, error) {
	if t <= 0 {
		return 0, ErrExpired
	}
	if !(price >= 0) || math.IsInf(price, 0) || !(fwd > 0) || !(k > 0) || !(df > 0) {
		return 0, fmt.Errorf("%w: invalid input (price %v, forward %v, strike %v)", ErrPriceOutOfBounds, price, fwd, k)
	}
	if !(price > lower) || !(price < upper) {
		return 0, fmt.Errorf("%w: price %v not inside (%v, %v)", ErrPriceOutOfBounds, price, lower, upper)
	}
	f := func(s float64) float64 { return black(kind, fwd, k, t, df, s) - price }
	vega := func(s float64) float64 {
		sd := s * math.Sqrt(t)
		d1 := (math.Log(fwd/k) + 0.5*sd*sd) / sd
		return df * fwd * normPDF(d1) * math.Sqrt(t)
	}
	lo, hi := 1e-9, 1.0
	if f(lo) > 0 {
		return 0, fmt.Errorf("%w: price %v implies volatility below %v", ErrPriceOutOfBounds, price, lo)
	}
	for f(hi) < 0 {
		hi *= 2
		if hi > 1e3 {
			return 0, fmt.Errorf("%w: price %v implies volatility above 1000", ErrPriceOutOfBounds, price)
		}
	}
	// Initial guess: Brenner-Subrahmanyam clamped into the bracket.
	s := math.Sqrt(2*math.Pi/t) * price / (df * fwd)
	if !(s > lo && s < hi) {
		s = 0.5 * (lo + hi)
	}
	// Safeguarded Newton (rtsafe style): bisect whenever Newton leaves the
	// bracket or does not shrink the step enough.
	dxOld := hi - lo
	dx := dxOld
	for i := 0; i < 300; i++ {
		fs := f(s)
		if fs == 0 {
			return s, nil
		}
		if fs < 0 {
			lo = s
		} else {
			hi = s
		}
		v := vega(s)
		ns := s - fs/v
		if !(v > 0) || !(ns > lo && ns < hi) || math.Abs(2*fs) > math.Abs(dxOld*v) {
			dxOld = dx
			dx = 0.5 * (hi - lo)
			ns = lo + dx
		} else {
			dxOld = dx
			dx = fs / v
		}
		if math.Abs(ns-s) <= 1e-15*math.Max(1, s) || hi-lo <= 1e-15 {
			return ns, nil
		}
		s = ns
	}
	return s, ErrNoConvergence
}

// ImpliedVolBSM returns the BSM volatility that reproduces price. It uses a
// bracketed safeguarded Newton/bisection search, so it also converges when the
// vega is tiny (deep in or out of the money). It returns ErrExpired when
// T <= 0 and an error wrapping ErrPriceOutOfBounds when price is not strictly
// between the discounted intrinsic (forward) value and the upper no-arbitrage
// bound (S*e^{-qT} for calls, K*e^{-rT} for puts), where the volatility would
// be 0 or infinite.
func ImpliedVolBSM(kind OptionKind, price, S, K, T, r, q float64) (float64, error) {
	df, dq := math.Exp(-r*T), math.Exp(-q*T)
	lower := math.Max(float64(kind)*(S*dq-K*df), 0)
	upper := K * df
	if kind == Call {
		upper = S * dq
	}
	return impliedVol(kind, price, S*math.Exp((r-q)*T), K, T, df, lower, upper)
}

// ImpliedVolBlack76 is ImpliedVolBSM for a futures option priced by Black76.
func ImpliedVolBlack76(kind OptionKind, price, F, K, T, r float64) (float64, error) {
	df := math.Exp(-r * T)
	upper := df * K
	if kind == Call {
		upper = df * F
	}
	return impliedVol(kind, price, F, K, T, df, df*Intrinsic(kind, F, K), upper)
}
