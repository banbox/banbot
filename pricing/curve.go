package pricing

import (
	"errors"
	"math"
	"sort"
	"strconv"
	"strings"
)

// ParseTenor converts a tenor string to years. The suffix is D (days), W
// (weeks), M (months) or Y (years), case-insensitive, with a positive decimal
// number in front ("18M", "1.5Y", "2W", "5D"). Convention: days/365,
// weeks/52, months/12, years as is. ok is false for anything else.
func ParseTenor(s string) (years float64, ok bool) {
	s = strings.ToUpper(strings.TrimSpace(s))
	if len(s) < 2 {
		return 0, false
	}
	v, err := strconv.ParseFloat(strings.TrimSpace(s[:len(s)-1]), 64)
	if err != nil || !(v > 0) || math.IsInf(v, 0) {
		return 0, false
	}
	switch s[len(s)-1] {
	case 'D':
		return v / 365, true
	case 'W':
		return v / 52, true
	case 'M':
		return v / 12, true
	case 'Y':
		return v, true
	}
	return 0, false
}

// Curve is a yield curve of (tenor in years, yield) points sorted by tenor.
type Curve struct {
	t, y []float64
}

// NewCurve builds a curve from tenor labels to yields (decimals). Labels that
// ParseTenor rejects and non-finite yields are ignored; labels that map to the
// same number of years ("12M", "1Y") keep the one with the greater label in
// string order, so the result is deterministic. It errors when no usable point is left.
func NewCurve(yields map[string]float64) (*Curve, error) {
	keys := make([]string, 0, len(yields))
	for k := range yields {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	byT := map[float64]float64{}
	for _, k := range keys {
		t, ok := ParseTenor(k)
		y := yields[k]
		if !ok || math.IsNaN(y) || math.IsInf(y, 0) {
			continue
		}
		byT[t] = y
	}
	if len(byT) == 0 {
		return nil, errors.New("pricing: curve needs at least one usable tenor point")
	}
	c := &Curve{}
	for t := range byT {
		c.t = append(c.t, t)
	}
	sort.Float64s(c.t)
	for _, t := range c.t {
		c.y = append(c.y, byT[t])
	}
	return c, nil
}

// Tenors returns the tenors in years, ascending (a copy).
func (c *Curve) Tenors() []float64 { return append([]float64(nil), c.t...) }

// At returns the yield at the given maturity in years by linear interpolation
// between neighbouring tenors; ok is false outside [min tenor, max tenor].
func (c *Curve) At(years float64) (float64, bool) {
	n := len(c.t)
	if math.IsNaN(years) || years < c.t[0] || years > c.t[n-1] {
		return 0, false
	}
	i := sort.SearchFloat64s(c.t, years) // first t >= years
	if c.t[i] == years {
		return c.y[i], true
	}
	w := (years - c.t[i-1]) / (c.t[i] - c.t[i-1])
	return c.y[i-1] + w*(c.y[i]-c.y[i-1]), true
}

// AtClamped is At with flat extrapolation beyond the first and last tenor.
func (c *Curve) AtClamped(years float64) float64 {
	n := len(c.t)
	switch {
	case years <= c.t[0]:
		return c.y[0]
	case years >= c.t[n-1]:
		return c.y[n-1]
	}
	y, _ := c.At(years)
	return y
}

// AtTenor is At for a tenor label; ok is false for an unparsable label or a
// tenor outside the curve.
func (c *Curve) AtTenor(s string) (float64, bool) {
	t, ok := ParseTenor(s)
	if !ok {
		return 0, false
	}
	return c.At(t)
}

// BondSpread returns yield minus the curve yield at the given maturity
// (decimal; 0.002 = 20 bp). ok is false when the maturity is outside the curve
// or c is nil.
func BondSpread(yield float64, c *Curve, years float64) (float64, bool) {
	if c == nil {
		return 0, false
	}
	b, ok := c.At(years)
	if !ok {
		return 0, false
	}
	return yield - b, true
}
