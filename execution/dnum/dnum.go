// Package dnum is the exact decimal number of the execution ledger.
//
// Dec has the value semantics of github.com/shopspring/decimal (an integer coefficient times a power of
// ten, the same exponent rules for Add/Sub/Mul, the same rounding modes) but keeps the coefficient in an
// int64 whenever it fits, so the arithmetic of a ledger (money, prices and quantities at a handful of
// decimals) never allocates. A coefficient that does not fit an int64, an exponent gap above 18 digits
// or an operation without a fast path is computed by shopspring/decimal and the result is converted
// back, so a result is always exactly what shopspring/decimal would give: the fast paths are an
// optimisation, not an approximation. dnum_test.go cross-checks every operation against
// shopspring/decimal on random and adversarial inputs.
//
// Dec holds no pointer: a coefficient beyond int64 is stored as a 127-bit magnitude plus sign, so a
// slice or struct of Dec is never scanned by the garbage collector.
//
// Overflow: the coefficient of a Dec is limited to the open interval (-2^127, 2^127), about 38 decimal
// digits (ledger values never come close). A result whose coefficient is outside it is first stripped of
// trailing zeros (the value is unchanged, only the exponent grows); when it still does not fit, the
// operation panics with ErrOverflow. The parsers and decoders (NewFromString, UnmarshalJSON,
// UnmarshalText, Scan, UnmarshalBinary) return an error wrapping ErrOverflow instead of panicking.
//
// shopspring/decimal stays at the boundaries that need it (Decimal/FromDecimal convert).
package dnum

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"strconv"

	"github.com/shopspring/decimal"
)

// Dec is an immutable decimal number: value = coefficient × 10^exp. The zero value is 0. Dec contains no
// pointer and is comparable, but == compares the representation (coefficient and exponent), not the
// value: use Equal.
//
// The coefficient is m when k is 0. Otherwise k is its sign (-1 or 1) and its magnitude is the 128-bit
// number hi:m (m holds the low word as raw bits), always below 2^127. A coefficient is held in the
// second form exactly when it does not fit an int64, or is math.MinInt64, so that negation and absolute
// value of the first form cannot overflow m and equal values have the same form.
type Dec struct {
	m  int64
	hi uint64
	e  int32
	k  int8
}

// OverflowError is the type of ErrOverflow.
type OverflowError struct{}

func (OverflowError) Error() string { return "dnum: coefficient does not fit 127 bits" }

// ErrOverflow is the value an operation panics with (and the parsers return) when the coefficient of the
// result needs more than 127 bits (about 38 decimal digits) even after trailing zeros are stripped.
var ErrOverflow error = OverflowError{}

// Zero is 0.
var Zero = Dec{}

// Powers of ten as literals: read-only tables, indexed on the arithmetic hot paths.
var (
	pow10i = [19]int64{1, 10, 100, 1000, 10000, 100000, 1000000, 10000000, 100000000, 1000000000, 10000000000, 100000000000, 1000000000000, 10000000000000, 100000000000000, 1000000000000000, 10000000000000000, 100000000000000000, 1000000000000000000}                        // 10^0 .. 10^18
	pow10u = [20]uint64{1, 10, 100, 1000, 10000, 100000, 1000000, 10000000, 100000000, 1000000000, 10000000000, 100000000000, 1000000000000, 10000000000000, 100000000000000, 1000000000000000, 10000000000000000, 100000000000000000, 1000000000000000000, 10000000000000000000} // 10^0 .. 10^19
	pow10f = [23]float64{1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22}                                                                                                                          // 10^0 .. 10^22, all exactly representable
)

func mk(m int64, e int32) Dec {
	if m == math.MinInt64 {
		return Dec{m: m, k: -1, e: e} // magnitude 2^63
	}
	return Dec{m: m, e: e}
}

var big10 = big.NewInt(10)

// tryFromBig converts b × 10^e; ok is false when the coefficient needs more than 127 bits even without
// its trailing zeros. b is not modified.
func tryFromBig(b *big.Int, e int32) (Dec, bool) {
	if b.IsInt64() {
		return mk(b.Int64(), e), true
	}
	if b.BitLen() > 127 {
		// strip trailing zeros: the value is unchanged
		x, q, r := new(big.Int).Set(b), new(big.Int), new(big.Int)
		for x.BitLen() > 127 {
			q.QuoRem(x, big10, r)
			if r.Sign() != 0 || e == math.MaxInt32 {
				return Dec{}, false
			}
			x, q = q, x
			e++
		}
		b = x
	}
	var d Dec
	words := b.Bits()
	if bits.UintSize == 64 {
		d.m = int64(words[0])
		if len(words) > 1 {
			d.hi = uint64(words[1])
		}
	} else {
		var u [2]uint64
		for i, x := range words {
			u[i/2] |= uint64(x) << (32 * uint(i%2))
		}
		d.m, d.hi = int64(u[0]), u[1]
	}
	d.e = e
	d.k = int8(b.Sign())
	return d, true
}

func fromBig(b *big.Int, e int32) Dec {
	d, ok := tryFromBig(b, e)
	if !ok {
		panic(ErrOverflow)
	}
	return d
}

// bigInt is the coefficient as a new big integer.
func (d Dec) bigInt() *big.Int {
	if d.k == 0 {
		return big.NewInt(d.m)
	}
	b := new(big.Int).SetUint64(d.hi)
	b.Lsh(b, 64).Or(b, new(big.Int).SetUint64(uint64(d.m)))
	if d.k < 0 {
		b.Neg(b)
	}
	return b
}

// New is value × 10^exp.
func New(value int64, exp int32) Dec { return mk(value, exp) }

// NewFromInt is value with exponent 0.
func NewFromInt(value int64) Dec { return mk(value, 0) }

// NewFromFloat is the shortest decimal that parses back to value (like decimal.NewFromFloat). It panics
// on NaN and infinities.
func NewFromFloat(value float64) Dec {
	if value == 0 {
		return Dec{}
	}
	if math.IsNaN(value) || math.IsInf(value, 0) {
		panic(fmt.Sprintf("Cannot create a Decimal from %v", value))
	}
	var buf [32]byte
	b := strconv.AppendFloat(buf[:0], value, 'e', -1, 64)
	neg := b[0] == '-'
	if neg {
		b = b[1:]
	}
	var i int
	for b[i] != 'e' {
		i++
	}
	digits, expDigits := b[:i], b[i+1:]
	var mant int64
	nd := 0
	for _, c := range digits {
		if c == '.' {
			continue
		}
		mant = mant*10 + int64(c-'0')
		nd++
	}
	if neg {
		mant = -mant
	}
	esign := 1
	switch expDigits[0] {
	case '-':
		esign = -1
		expDigits = expDigits[1:]
	case '+':
		expDigits = expDigits[1:]
	}
	e := 0
	for _, c := range expDigits {
		e = e*10 + int(c-'0')
	}
	return Dec{m: mant, e: int32(esign*e - nd + 1)}
}

// NewFromString parses a decimal (see decimal.NewFromString for the accepted syntax).
func NewFromString(s string) (Dec, error) {
	if d, ok := parsePlain(s); fast && ok {
		return d, nil
	}
	x, err := decimal.NewFromString(s)
	if err != nil {
		return Dec{}, err
	}
	return fromDecimalErr(x)
}

// RequireFromString is NewFromString that panics on error.
func RequireFromString(s string) Dec {
	d, err := NewFromString(s)
	if err != nil {
		if errors.Is(err, ErrOverflow) {
			panic(ErrOverflow)
		}
		panic(err)
	}
	return d
}

// parsePlain handles [-]digits[.digits] with at most 18 digits.
func parsePlain(s string) (Dec, bool) {
	i := 0
	neg := false
	if i < len(s) && s[i] == '-' {
		neg = true
		i++
	}
	var m int64
	nd, frac := 0, -1
	for ; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= '0' && c <= '9':
			m = m*10 + int64(c-'0')
			nd++
			if frac >= 0 {
				frac++
			}
		case c == '.' && frac < 0 && nd > 0:
			frac = 0
		default:
			return Dec{}, false
		}
		if nd > 18 {
			return Dec{}, false
		}
	}
	if nd == 0 || frac == 0 {
		return Dec{}, false
	}
	if frac < 0 {
		frac = 0
	}
	if neg {
		m = -m
	}
	return Dec{m: m, e: int32(-frac)}, true
}

// FromDecimal converts a shopspring decimal exactly.
func FromDecimal(d decimal.Decimal) Dec {
	if d.NumDigits() <= 18 {
		return Dec{m: d.CoefficientInt64(), e: d.Exponent()}
	}
	return fromBig(d.Coefficient(), d.Exponent())
}

// fromDecimalErr is FromDecimal that reports an overflow as an error.
func fromDecimalErr(d decimal.Decimal) (Dec, error) {
	if d.NumDigits() <= 18 {
		return Dec{m: d.CoefficientInt64(), e: d.Exponent()}, nil
	}
	v, ok := tryFromBig(d.Coefficient(), d.Exponent())
	if !ok {
		return Dec{}, fmt.Errorf("%w: %s", ErrOverflow, d.String())
	}
	return v, nil
}

// Decimal converts to a shopspring decimal exactly.
func (d Dec) Decimal() decimal.Decimal {
	if d.k != 0 {
		return decimal.NewFromBigInt(d.bigInt(), d.e)
	}
	return decimal.New(d.m, d.e)
}

// FromDecimals converts a slice.
func FromDecimals(in []decimal.Decimal) []Dec {
	out := make([]Dec, len(in))
	for i, v := range in {
		out[i] = FromDecimal(v)
	}
	return out
}

func slow2(a, b Dec, f func(x, y decimal.Decimal) decimal.Decimal) Dec {
	return FromDecimal(f(a.Decimal(), b.Decimal()))
}

// ---- inspection ----

// Sign is -1, 0 or 1.
func (d Dec) Sign() int {
	if d.k != 0 {
		return int(d.k)
	}
	switch {
	case d.m > 0:
		return 1
	case d.m < 0:
		return -1
	}
	return 0
}

func (d Dec) IsZero() bool     { return d.k == 0 && d.m == 0 }
func (d Dec) IsPositive() bool { return d.Sign() > 0 }
func (d Dec) IsNegative() bool { return d.Sign() < 0 }

// Exponent is the power of ten of the coefficient.
func (d Dec) Exponent() int32 { return d.e }

// CoefficientInt64 is the coefficient, truncated to 64 bits when it is larger.
func (d Dec) CoefficientInt64() int64 {
	if d.k != 0 {
		return d.bigInt().Int64()
	}
	return d.m
}

// Coefficient is a copy of the coefficient.
func (d Dec) Coefficient() *big.Int {
	return d.bigInt()
}

// IsSmall reports whether the number is held without a big integer (its arithmetic does not allocate).
func (d Dec) IsSmall() bool { return d.k == 0 }

// ---- arithmetic ----

func addInt(a, b int64) (int64, bool) {
	s := a + b
	return s, (a^s)&(b^s) >= 0
}

func mulPow10(m int64, n int32) (int64, bool) {
	if n < 0 || n > 18 {
		return 0, false
	}
	if n == 0 {
		return m, true
	}
	hi, lo := bits.Mul64(absU(m), pow10u[n])
	if hi != 0 || lo > math.MaxInt64 {
		return 0, false
	}
	if m < 0 {
		return -int64(lo), true
	}
	return int64(lo), true
}

func absU(m int64) uint64 {
	if m < 0 {
		return uint64(-m)
	}
	return uint64(m)
}

// Add returns d + o; the exponent is the smaller of the two, like decimal.Add.
func (d Dec) Add(o Dec) Dec {
	if fast && d.k == 0 && o.k == 0 {
		switch {
		case d.e == o.e:
			if s, ok := addInt(d.m, o.m); ok {
				return mk(s, d.e)
			}
		case d.e > o.e:
			if x, ok := mulPow10(d.m, d.e-o.e); ok {
				if s, ok := addInt(x, o.m); ok {
					return mk(s, o.e)
				}
			}
		default:
			if x, ok := mulPow10(o.m, o.e-d.e); ok {
				if s, ok := addInt(d.m, x); ok {
					return mk(s, d.e)
				}
			}
		}
	}
	return slow2(d, o, decimal.Decimal.Add)
}

// Sub returns d - o.
func (d Dec) Sub(o Dec) Dec {
	if fast && d.k == 0 && o.k == 0 {
		return d.Add(Dec{m: -o.m, e: o.e})
	}
	return slow2(d, o, decimal.Decimal.Sub)
}

// Neg returns -d.
func (d Dec) Neg() Dec {
	if d.k == 0 {
		return Dec{m: -d.m, e: d.e}
	}
	d.k = -d.k
	return d
}

// Abs returns |d|.
func (d Dec) Abs() Dec {
	if d.k == 0 {
		if d.m < 0 {
			return Dec{m: -d.m, e: d.e}
		}
		return d
	}
	d.k = 1
	return d
}

// Mul returns d × o; the exponents add.
func (d Dec) Mul(o Dec) Dec {
	if fast && d.k == 0 && o.k == 0 {
		if e := int64(d.e) + int64(o.e); e >= math.MinInt32 && e <= math.MaxInt32 {
			hi, lo := bits.Mul64(absU(d.m), absU(o.m))
			if hi == 0 && lo <= math.MaxInt64 {
				m := int64(lo)
				if (d.m < 0) != (o.m < 0) {
					m = -m
				}
				return Dec{m: m, e: int32(e)}
			}
		}
	}
	return slow2(d, o, decimal.Decimal.Mul)
}

// Cmp compares two numbers: -1, 0 or 1.
func (d Dec) Cmp(o Dec) int {
	if fast && d.k == 0 && o.k == 0 {
		if d.e == o.e {
			switch {
			case d.m < o.m:
				return -1
			case d.m > o.m:
				return 1
			}
			return 0
		}
		sa, sb := d.Sign(), o.Sign()
		if sa != sb {
			if sa < sb {
				return -1
			}
			return 1
		}
		if sa == 0 {
			return 0
		}
		// same sign, nonzero, different exponents: bring the larger exponent down
		x, y, e, flip := absU(d.m), absU(o.m), int64(d.e)-int64(o.e), false
		if e < 0 {
			x, y, e, flip = y, x, -e, true // compare |o| scaled against |d|, result mirrored
		}
		if e <= 19 {
			hi, lo := bits.Mul64(x, pow10u[e])
			var c int
			switch {
			case hi != 0:
				c = 1
			case lo > y:
				c = 1
			case lo < y:
				c = -1
			}
			if flip {
				c = -c
			}
			if sa < 0 {
				c = -c
			}
			return c
		}
		// the side with the larger exponent is at least 10^20 times its coefficient: it is the larger one
		c := 1
		if flip {
			c = -1
		}
		if sa < 0 {
			c = -c
		}
		return c
	}
	return d.Decimal().Cmp(o.Decimal())
}

func (d Dec) Equal(o Dec) bool              { return d.Cmp(o) == 0 }
func (d Dec) Equals(o Dec) bool             { return d.Cmp(o) == 0 }
func (d Dec) LessThan(o Dec) bool           { return d.Cmp(o) < 0 }
func (d Dec) LessThanOrEqual(o Dec) bool    { return d.Cmp(o) <= 0 }
func (d Dec) GreaterThan(o Dec) bool        { return d.Cmp(o) > 0 }
func (d Dec) GreaterThanOrEqual(o Dec) bool { return d.Cmp(o) >= 0 }
func (d Dec) Compare(o Dec) int             { return d.Cmp(o) }

// Max returns the largest of its arguments (the first of equal ones).
func Max(first Dec, rest ...Dec) Dec {
	m := first
	for _, v := range rest {
		if v.Cmp(m) > 0 {
			m = v
		}
	}
	return m
}

// Min returns the smallest of its arguments (the first of equal ones).
func Min(first Dec, rest ...Dec) Dec {
	m := first
	for _, v := range rest {
		if v.Cmp(m) < 0 {
			m = v
		}
	}
	return m
}

// quoCore is trunc(a × b × 10^k / c) with its remainder for k in [-19, 19], computed in 128 bits. It
// returns the effective divisor (c × 10^-k when k < 0) the remainder is relative to. ok is false when an
// intermediate or the quotient does not fit (the caller then takes the general path).
func quoCore(a, b uint64, k int64, c uint64) (q, r, div uint64, ok bool) {
	hi, lo := bits.Mul64(a, b)
	div = c
	switch {
	case k >= 0 && k <= 19:
		h2, l2 := bits.Mul64(lo, pow10u[k])
		h3, l3 := bits.Mul64(hi, pow10u[k])
		var carry uint64
		hi, carry = bits.Add64(h2, l3, 0)
		lo = l2
		if h3 != 0 || carry != 0 {
			return 0, 0, 0, false
		}
	case k < 0 && k >= -19:
		h, l := bits.Mul64(div, pow10u[-k])
		if h != 0 {
			return 0, 0, 0, false
		}
		div = l
	default:
		return 0, 0, 0, false
	}
	if div == 0 || hi/div != 0 {
		return 0, 0, 0, false
	}
	q, r = bits.Div64(hi%div, lo, div)
	return q, r, div, true
}

// Div divides to 16 decimals like decimal.Div.
func (d Dec) Div(o Dec) Dec { return d.DivRound(o, 16) }

// DivRound divides and rounds half away from zero to precision decimals.
func (d Dec) DivRound(o Dec, precision int32) Dec {
	if fast && d.k == 0 && o.k == 0 {
		k := int64(d.e) - int64(o.e) + int64(precision)
		if q, r, div, ok := quoCore(absU(d.m), 1, k, absU(o.m)); ok {
			if r >= div-r { // 2r >= div, without overflow
				q++
			}
			if q <= math.MaxInt64 {
				m := int64(q)
				if (d.m < 0) != (o.m < 0) {
					m = -m
				}
				return Dec{m: m, e: -precision}
			}
		}
	}
	return FromDecimal(d.Decimal().DivRound(o.Decimal(), precision))
}

// QuoRem is decimal.QuoRem: the quotient truncated to precision decimals and the remainder.
func (d Dec) QuoRem(o Dec, precision int32) (Dec, Dec) {
	if fast && d.k == 0 && o.k == 0 {
		k := int64(d.e) - int64(o.e) + int64(precision)
		if q, r, _, ok := quoCore(absU(d.m), 1, k, absU(o.m)); ok && q <= math.MaxInt64 {
			qm, rm := int64(q), int64(r)
			if (d.m < 0) != (o.m < 0) {
				qm = -qm
			}
			if d.m < 0 {
				rm = -rm
			}
			rexp := int64(d.e)
			if k >= 0 {
				rexp = int64(o.e) - int64(precision)
			}
			return Dec{m: qm, e: -precision}, Dec{m: rm, e: int32(rexp)}
		}
	}
	q, r := d.Decimal().QuoRem(o.Decimal(), precision)
	return FromDecimal(q), FromDecimal(r)
}

// MulDivInt is d × n / den truncated toward zero at scale decimals, exactly
// d.Mul(NewFromInt(n)).QuoRem(NewFromInt(den), scale)'s quotient, without a big integer when the
// intermediate product fits 128 bits.
func (d Dec) MulDivInt(n, den int64, scale int32) Dec {
	if fast && d.k == 0 && n != math.MinInt64 && den != math.MinInt64 {
		if q, _, _, ok := quoCore(absU(d.m), absU(n), int64(d.e)+int64(scale), absU(den)); ok && q <= math.MaxInt64 {
			m := int64(q)
			if (d.m < 0) != (n < 0) != (den < 0) {
				m = -m
			}
			return Dec{m: m, e: -scale}
		}
	}
	// the product is formed by shopspring/decimal: only the quotient has to fit
	q, _ := d.Decimal().Mul(decimal.NewFromInt(n)).QuoRem(decimal.NewFromInt(den), scale)
	return FromDecimal(q)
}

// pow10big is 10^n as a big integer.
func pow10big(n int64) *big.Int { return new(big.Int).Exp(big.NewInt(10), big.NewInt(n), nil) }

// Round rounds to places decimals, half away from zero (decimal.Round).
func (d Dec) Round(places int32) Dec {
	if d.e == -places {
		return d
	}
	if fast && d.k == 0 {
		t := int64(-places) - 1 // exponent of the working value
		var v int64
		ok := true
		switch diff := t - int64(d.e); {
		case diff == 0:
			v = d.m
		case diff < -18:
			ok = false
		case diff < 0: // more digits are needed than held: scale up
			v, ok = mulPow10(d.m, int32(-diff))
		case diff > 18: // everything is dropped
			v = 0
		default:
			v = d.m / pow10i[diff]
		}
		if ok {
			if v < 0 {
				v, ok = addInt(v, -5)
			} else {
				v, ok = addInt(v, 5)
			}
			if ok {
				return mk(v/10, -places)
			}
		}
	}
	return FromDecimal(d.Decimal().Round(places))
}

// RoundCeil rounds toward +infinity to places decimals.
func (d Dec) RoundCeil(places int32) Dec {
	return d.roundDir(places, 1, decimal.Decimal.RoundCeil)
}

// RoundFloor rounds toward -infinity to places decimals.
func (d Dec) RoundFloor(places int32) Dec {
	return d.roundDir(places, -1, decimal.Decimal.RoundFloor)
}

// roundDir implements RoundCeil (dir 1) and RoundFloor (dir -1) for small numbers.
func (d Dec) roundDir(places int32, dir int, slow func(decimal.Decimal, int32) decimal.Decimal) Dec {
	if fast && d.k == 0 {
		t := int64(-places)
		switch {
		case int64(d.e) >= t: // exact: scale up to the target exponent
			if m, ok := mulPow10(d.m, int32(min(int64(d.e)-t, 19))); ok && int64(d.e)-t <= 18 {
				return mk(m, -places)
			}
		default:
			if diff := t - int64(d.e); diff <= 18 {
				p := pow10i[diff]
				q, r := d.m/p, d.m%p
				if dir > 0 && r > 0 {
					q++
				} else if dir < 0 && r < 0 {
					q--
				}
				return mk(q, -places)
			}
		}
	}
	return FromDecimal(slow(d.Decimal(), places))
}

// RoundDown rounds toward zero to places decimals.
func (d Dec) RoundDown(places int32) Dec { return FromDecimal(d.Decimal().RoundDown(places)) }

// RoundUp rounds away from zero to places decimals.
func (d Dec) RoundUp(places int32) Dec { return FromDecimal(d.Decimal().RoundUp(places)) }

// RoundBank rounds half to even.
func (d Dec) RoundBank(places int32) Dec { return FromDecimal(d.Decimal().RoundBank(places)) }

// Truncate drops digits beyond precision decimals without rounding.
func (d Dec) Truncate(precision int32) Dec {
	if int64(-precision) > int64(d.e) {
		return FromDecimal(d.Decimal().Truncate(precision))
	}
	return d
}

// Floor is the nearest integer at or below d (exponent 0 unless d already has a non-negative exponent).
func (d Dec) Floor() Dec {
	if d.e >= 0 {
		return d
	}
	if fast && d.k == 0 && d.e >= -18 {
		p := pow10i[-d.e]
		q := d.m / p
		if d.m%p < 0 {
			q--
		}
		return mk(q, 0)
	}
	return FromDecimal(d.Decimal().Floor())
}

// Ceil is the nearest integer at or above d.
func (d Dec) Ceil() Dec {
	if d.e >= 0 {
		return d
	}
	if fast && d.k == 0 && d.e >= -18 {
		p := pow10i[-d.e]
		q := d.m / p
		if d.m%p > 0 {
			q++
		}
		return mk(q, 0)
	}
	return FromDecimal(d.Decimal().Ceil())
}

// IntPart is the integer part truncated toward zero.
func (d Dec) IntPart() int64 { return d.Decimal().IntPart() }

// Shift multiplies by 10^shift (exponent change only).
func (d Dec) Shift(shift int32) Dec {
	if e := int64(d.e) + int64(shift); e >= math.MinInt32 && e <= math.MaxInt32 {
		d.e = int32(e)
		return d
	}
	return FromDecimal(d.Decimal().Shift(shift))
}

// IsInteger reports whether the value has no fractional part.
func (d Dec) IsInteger() bool { return d.Decimal().IsInteger() }

// NumDigits is the number of digits of the coefficient.
func (d Dec) NumDigits() int {
	if d.k == 0 {
		u := absU(d.m)
		if u == 0 {
			return 1
		}
		n := bits.Len64(u) * 1233 >> 12
		if u >= pow10u[n] {
			n++
		}
		return n
	}
	return d.Decimal().NumDigits()
}

// Normalize removes trailing zeros of the coefficient (value unchanged).
func (d Dec) Normalize() Dec { return FromDecimal(d.Decimal().Normalize()) }

// Canonical is Normalize for small numbers without allocation; zero is {0, exp 0}. Two numbers of equal
// value have equal canonical forms, so (CoefficientInt64, Exponent) of the result is a stable identity.
func (d Dec) Canonical() Dec {
	if d.k != 0 {
		return d.Normalize()
	}
	if d.m == 0 {
		return Dec{}
	}
	m, e := d.m, int64(d.e)
	for m%10 == 0 {
		m /= 10
		e++
	}
	if e > math.MaxInt32 {
		return d.Normalize()
	}
	return Dec{m: m, e: int32(e)}
}

// ---- conversion and text ----

// InexactFloat64 is the nearest float64.
func (d Dec) InexactFloat64() float64 {
	if fast && d.k == 0 {
		if d.m == 0 {
			return 0
		}
		if d.m >= -1<<53 && d.m <= 1<<53 {
			f := float64(d.m)
			switch {
			case d.e == 0:
				return f
			case d.e < 0 && d.e >= -22:
				return f / pow10f[-d.e]
			case d.e > 0 && d.e <= 22:
				// the product is exact only below 2^53; otherwise correctly rounded by the single multiply
				return f * pow10f[d.e]
			}
		}
	}
	return d.Decimal().InexactFloat64()
}

// Float64 is the nearest float64 and whether it is exact.
func (d Dec) Float64() (float64, bool) { return d.Decimal().Float64() }

// String is the plain decimal text without trailing zeros (decimal.String).
func (d Dec) String() string {
	if !fast || d.k != 0 || d.e > 40 || d.e < -40 {
		return d.Decimal().String()
	}
	var buf [72]byte
	return string(d.AppendString(buf[:0]))
}

// AppendString appends String() to buf for a number held in an int64 within a modest exponent range;
// others use the general path.
func (d Dec) AppendString(buf []byte) []byte {
	if !fast || d.k != 0 || d.e > 40 || d.e < -40 {
		return append(buf, d.Decimal().String()...)
	}
	if d.m == 0 {
		return append(buf, '0')
	}
	u := absU(d.m)
	var tmp [24]byte
	digits := strconv.AppendUint(tmp[:0], u, 10)
	if d.m < 0 {
		buf = append(buf, '-')
	}
	switch {
	case d.e >= 0:
		buf = append(buf, digits...)
		for i := int32(0); i < d.e; i++ {
			buf = append(buf, '0')
		}
	default:
		k := int(-d.e)
		var intPart, frac []byte
		zeros := 0
		if len(digits) > k {
			intPart, frac = digits[:len(digits)-k], digits[len(digits)-k:]
		} else {
			intPart, frac, zeros = []byte{'0'}, digits, k-len(digits)
		}
		for len(frac) > 0 && frac[len(frac)-1] == '0' {
			frac = frac[:len(frac)-1]
		}
		buf = append(buf, intPart...)
		if len(frac) > 0 {
			buf = append(buf, '.')
			for ; zeros > 0; zeros-- {
				buf = append(buf, '0')
			}
			buf = append(buf, frac...)
		}
	}
	return buf
}

// StringFixed is the text rounded to places decimals.
func (d Dec) StringFixed(places int32) string { return d.Decimal().StringFixed(places) }

// Format implements fmt.Formatter like decimal.Decimal.
func (d Dec) Format(f fmt.State, verb rune) { d.Decimal().Format(f, verb) }

// MarshalJSON writes the quoted plain text.
func (d Dec) MarshalJSON() ([]byte, error) {
	var buf [74]byte
	b := append(buf[:0], '"')
	b = d.AppendString(b)
	b = append(b, '"')
	return append([]byte(nil), b...), nil
}

// UnmarshalJSON reads a quoted or bare number; null leaves d unchanged.
func (d *Dec) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		return nil
	}
	s := string(data)
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		s = s[1 : len(s)-1]
	}
	v, err := NewFromString(s)
	*d = v
	if err != nil {
		return fmt.Errorf("error decoding string '%s': %w", string(data), err)
	}
	return nil
}

// MarshalText implements encoding.TextMarshaler.
func (d Dec) MarshalText() ([]byte, error) { return []byte(d.String()), nil }

// UnmarshalText implements encoding.TextUnmarshaler.
func (d *Dec) UnmarshalText(text []byte) error {
	v, err := NewFromString(string(text))
	*d = v
	if err != nil {
		return fmt.Errorf("error decoding string '%s': %w", string(text), err)
	}
	return nil
}

// Value implements driver.Valuer.
func (d Dec) Value() (driver.Value, error) { return d.String(), nil }

// Scan implements sql.Scanner like decimal.Decimal.Scan.
func (d *Dec) Scan(value any) error {
	var x decimal.Decimal
	if err := x.Scan(value); err != nil {
		return err
	}
	v, err := fromDecimalErr(x)
	if err != nil {
		return err
	}
	*d = v
	return nil
}

// MarshalBinary implements encoding.BinaryMarshaler.
func (d Dec) MarshalBinary() ([]byte, error) { return d.Decimal().MarshalBinary() }

// UnmarshalBinary implements encoding.BinaryUnmarshaler.
func (d *Dec) UnmarshalBinary(data []byte) error {
	var x decimal.Decimal
	if err := x.UnmarshalBinary(data); err != nil {
		return err
	}
	v, err := fromDecimalErr(x)
	if err != nil {
		return err
	}
	*d = v
	return nil
}

// BigInt is the integer component (decimal.BigInt).
func (d Dec) BigInt() *big.Int { return d.Decimal().BigInt() }

// Rat is the exact fraction.
func (d Dec) Rat() *big.Rat { return d.Decimal().Rat() }

// BigFloat is the value as a big.Float.
func (d Dec) BigFloat() *big.Float { return d.Decimal().BigFloat() }
