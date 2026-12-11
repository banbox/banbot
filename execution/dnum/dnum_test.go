package dnum

import (
	"encoding/json"
	"math"
	"math/big"
	"math/rand"
	"os"
	"strconv"
	"testing"

	"github.com/shopspring/decimal"
)

// The property tests below compare every operation with shopspring/decimal: the result must have the
// same value, the same exponent (so the same text) and the same coefficient.

func randCoef(r *rand.Rand) *big.Int {
	switch r.Intn(12) {
	case 0:
		return big.NewInt(0)
	case 1:
		return big.NewInt(int64(r.Intn(21)) - 10)
	case 2: // ledger sized
		return big.NewInt(r.Int63n(2_000_000_000) - 1_000_000_000)
	case 3: // large crypto quantity in 1e-8 steps
		return big.NewInt(r.Int63n(1e15) - 5e14)
	case 4: // near the int64 edge
		v := big.NewInt(math.MaxInt64 - r.Int63n(1000))
		if r.Intn(2) == 0 {
			v.Neg(v)
		}
		return v
	case 5: // around MinInt64
		return new(big.Int).Add(big.NewInt(math.MinInt64), big.NewInt(r.Int63n(3)-1))
	case 6: // beyond int64
		v := new(big.Int).Mul(big.NewInt(r.Int63()), big.NewInt(r.Int63n(1e6)+1))
		if r.Intn(2) == 0 {
			v.Neg(v)
		}
		return v
	case 7: // power of ten
		v := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(r.Intn(24))), nil)
		if r.Intn(2) == 0 {
			v.Neg(v)
		}
		return v
	case 8: // multiple of a power of ten
		v := new(big.Int).Mul(big.NewInt(r.Int63n(1e6)+1), new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(r.Intn(15))), nil))
		if r.Intn(2) == 0 {
			v.Neg(v)
		}
		return v
	default:
		return big.NewInt(r.Int63n(1e12) - 5e11)
	}
}

func randExp(r *rand.Rand) int32 {
	switch r.Intn(10) {
	case 0:
		return int32(r.Intn(13)) // large numbers
	case 1:
		return -int32(r.Intn(41)) - 10 // tiny prices, 1e-10 .. 1e-50
	case 2:
		return int32(r.Intn(121)) - 60
	default:
		return -int32(r.Intn(13)) // ledger scales
	}
}

func randPair(r *rand.Rand) (Dec, decimal.Decimal) {
	b, e := randCoef(r), randExp(r)
	d := decimal.NewFromBigInt(b, e)
	return FromDecimal(d), d
}

func same(t *testing.T, what string, got Dec, want decimal.Decimal, args ...any) {
	t.Helper()
	g := got.Decimal()
	if got.Exponent() != want.Exponent() || !g.Equal(want) || got.String() != want.String() || got.Coefficient().Cmp(want.Coefficient()) != 0 {
		t.Fatalf("%s %v: got %s (exp %d) want %s (exp %d)", what, args, got.String(), got.Exponent(), want.String(), want.Exponent())
	}
	if got.IsSmall() != (want.Coefficient().IsInt64() && want.Coefficient().Int64() != math.MinInt64) {
		t.Fatalf("%s %v: small flag is %v for %s", what, args, got.IsSmall(), want)
	}
}

const rounds = 400_000

// seedBase shifts every test's seed: DNUM_SEED=<n> go test ./execution/dnum explores other inputs.
var seedBase = func() int64 {
	n, _ := strconv.ParseInt(os.Getenv("DNUM_SEED"), 10, 64)
	return n * 1000
}()

func TestConvertRoundTrip(t *testing.T) {
	r := rand.New(rand.NewSource(seedBase + 1))
	for i := 0; i < rounds; i++ {
		a, ad := randPair(r)
		same(t, "roundtrip", a, ad)
		same(t, "decimal roundtrip", FromDecimal(a.Decimal()), ad)
		if got, want := a.Sign(), ad.Sign(); got != want {
			t.Fatalf("sign %s: %d %d", ad, got, want)
		}
		same(t, "neg", a.Neg(), ad.Neg(), ad)
		same(t, "abs", a.Abs(), ad.Abs(), ad)
		if a.IsZero() != ad.IsZero() || a.IsPositive() != ad.IsPositive() || a.IsNegative() != ad.IsNegative() {
			t.Fatalf("predicates %s", ad)
		}
		if a.NumDigits() != ad.NumDigits() {
			t.Fatalf("digits %s", ad)
		}
		if a.CoefficientInt64() != ad.CoefficientInt64() {
			t.Fatalf("coef %s", ad)
		}
	}
}

func TestBinaryOps(t *testing.T) {
	r := rand.New(rand.NewSource(seedBase + 2))
	for i := 0; i < rounds*3; i++ {
		a, ad := randPair(r)
		var b Dec
		var bd decimal.Decimal
		if r.Intn(3) == 0 { // same exponent, the common ledger case
			bb := randCoef(r)
			bd = decimal.NewFromBigInt(bb, ad.Exponent())
			b = FromDecimal(bd)
		} else {
			b, bd = randPair(r)
		}
		same(t, "add", a.Add(b), ad.Add(bd), ad, bd)
		same(t, "sub", a.Sub(b), ad.Sub(bd), ad, bd)
		same(t, "mul", a.Mul(b), ad.Mul(bd), ad, bd)
		if got, want := a.Cmp(b), ad.Cmp(bd); got != want {
			t.Fatalf("cmp %s %s: %d %d", ad, bd, got, want)
		}
		if a.Equal(b) != ad.Equal(bd) || a.LessThan(b) != ad.LessThan(bd) || a.GreaterThan(b) != ad.GreaterThan(bd) ||
			a.LessThanOrEqual(b) != ad.LessThanOrEqual(bd) || a.GreaterThanOrEqual(b) != ad.GreaterThanOrEqual(bd) {
			t.Fatalf("comparison helpers %s %s", ad, bd)
		}
		same(t, "max", Max(a, b), decimal.Max(ad, bd), ad, bd)
		same(t, "min", Min(a, b), decimal.Min(ad, bd), ad, bd)
		if !bd.IsZero() && ad.Exponent()-bd.Exponent() < 200 && ad.Exponent()-bd.Exponent() > -200 {
			same(t, "div", a.Div(b), ad.Div(bd), ad, bd)
			p := int32(r.Intn(20))
			same(t, "divround", a.DivRound(b, p), ad.DivRound(bd, p), ad, bd, p)
			q, rem := a.QuoRem(b, p)
			qd, rd := ad.QuoRem(bd, p)
			same(t, "quo", q, qd, ad, bd, p)
			same(t, "rem", rem, rd, ad, bd, p)
		}
	}
}

func TestRounding(t *testing.T) {
	r := rand.New(rand.NewSource(seedBase + 3))
	for i := 0; i < rounds*3; i++ {
		a, ad := randPair(r)
		places := int32(r.Intn(24)) - 4
		if r.Intn(8) == 0 {
			places = int32(r.Intn(120)) - 60
		}
		same(t, "round", a.Round(places), ad.Round(places), ad, places)
		same(t, "ceil", a.RoundCeil(places), ad.RoundCeil(places), ad, places)
		same(t, "floor", a.RoundFloor(places), ad.RoundFloor(places), ad, places)
		same(t, "rounddown", a.RoundDown(places), ad.RoundDown(places), ad, places)
		same(t, "roundup", a.RoundUp(places), ad.RoundUp(places), ad, places)
		same(t, "truncate", a.Truncate(places), ad.Truncate(places), ad, places)
		if ad.Exponent() > -100 && ad.Exponent() < 100 {
			same(t, "Floor", a.Floor(), ad.Floor(), ad)
			same(t, "Ceil", a.Ceil(), ad.Ceil(), ad)
		}
		if ad.Exponent() > -50 && ad.Exponent() < 50 {
			same(t, "shift", a.Shift(places), ad.Shift(places), ad, places)
		}
	}
}

func TestMulDivInt(t *testing.T) {
	r := rand.New(rand.NewSource(seedBase + 4))
	ints := func() int64 {
		switch r.Intn(5) {
		case 0:
			return r.Int63n(10) + 1
		case 1:
			return r.Int63n(1e9) + 1
		case 2:
			return r.Int63n(1e15) + 1
		case 3:
			return math.MaxInt64 - r.Int63n(10)
		}
		return r.Int63n(1e4) + 1
	}
	for i := 0; i < rounds*3; i++ {
		a, ad := randPair(r)
		n, d := ints(), ints()
		if r.Intn(4) == 0 {
			n = -n
		}
		if r.Intn(8) == 0 {
			d = -d
		}
		if r.Intn(10) == 0 {
			n = 0
		}
		scale := int32(r.Intn(14))
		if ad.Exponent() < -150 || ad.Exponent() > 150 {
			continue
		}
		want, _ := ad.Mul(decimal.NewFromInt(n)).QuoRem(decimal.NewFromInt(d), scale)
		same(t, "muldiv", a.MulDivInt(n, d, scale), want, ad, n, d, scale)
	}
}

func TestFloat(t *testing.T) {
	r := rand.New(rand.NewSource(seedBase + 5))
	for i := 0; i < rounds*3; i++ {
		a, ad := randPair(r)
		if got, want := a.InexactFloat64(), ad.InexactFloat64(); got != want {
			t.Fatalf("float %s: %v %v", ad, got, want)
		}
		var f float64
		switch r.Intn(6) {
		case 0:
			f = r.Float64()
		case 1:
			f = r.Float64() * 1e5
		case 2:
			f = math.Round(r.Float64()*1e8) / 1e8
		case 3:
			f = (r.Float64() - 0.5) * math.Pow(10, float64(r.Intn(40)-20))
		case 4:
			f = float64(r.Int63n(1e10)) * 0.0001
		default:
			f = math.Float64frombits(r.Uint64())
			if math.IsNaN(f) || math.IsInf(f, 0) {
				continue
			}
		}
		same(t, "fromfloat", NewFromFloat(f), decimal.NewFromFloat(f), f)
		if got := NewFromFloat(f).InexactFloat64(); got != f && math.Abs(f) < 1e300 && math.Abs(f) > 1e-300 {
			t.Fatalf("float round trip %v: %v", f, got)
		}
	}
	same(t, "zero float", NewFromFloat(0), decimal.NewFromFloat(0))
	for _, f := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		func() {
			defer func() {
				if recover() == nil {
					t.Fatalf("NewFromFloat(%v) did not panic", f)
				}
			}()
			NewFromFloat(f)
		}()
	}
}

func TestTextAndJSON(t *testing.T) {
	r := rand.New(rand.NewSource(seedBase + 6))
	for i := 0; i < rounds*2; i++ {
		a, ad := randPair(r)
		if a.String() != ad.String() {
			t.Fatalf("string %s: %s", ad, a.String())
		}
		raw, err := json.Marshal(a)
		if err != nil {
			t.Fatal(err)
		}
		want, _ := json.Marshal(ad)
		if string(raw) != string(want) {
			t.Fatalf("json %s != %s", raw, want)
		}
		var back Dec
		if err := json.Unmarshal(raw, &back); err != nil {
			t.Fatal(err)
		}
		var backD decimal.Decimal
		if err := json.Unmarshal(raw, &backD); err != nil {
			t.Fatal(err)
		}
		same(t, "json round trip", back, backD, string(raw))
		parsed, err := NewFromString(ad.String())
		pd, _ := decimal.NewFromString(ad.String())
		if err != nil {
			t.Fatal(err)
		}
		same(t, "parse", parsed, pd, ad.String())
		c := a.Canonical()
		cd := ad.Normalize()
		if c.Exponent() != cd.Exponent() && !ad.IsZero() || !c.Equal(a) {
			t.Fatalf("canonical %s: %s exp %d vs %d", ad, c, c.Exponent(), cd.Exponent())
		}
		if a.StringFixed(4) != ad.StringFixed(4) {
			t.Fatalf("stringfixed %s", ad)
		}
	}
	for _, s := range []string{"0", "-0", "0.0", "1.50", "-1.50", "007", "1e3", "1E-3", "+5", ".5", "5.", "", "-", "abc", "1.2.3", "123456789012345678", "1234567890123456789", "0.000000000000000001", "-9223372036854775808", "9223372036854775808"} {
		got, err1 := NewFromString(s)
		want, err2 := decimal.NewFromString(s)
		if (err1 == nil) != (err2 == nil) {
			t.Fatalf("parse %q: errors %v %v", s, err1, err2)
		}
		if err1 == nil {
			same(t, "parse", got, want, s)
		}
	}
}

func TestZeroValueAndNullJSON(t *testing.T) {
	var z Dec
	if !z.IsZero() || z.String() != "0" || z.Sign() != 0 {
		t.Fatal("zero value")
	}
	v := NewFromInt(7)
	if err := json.Unmarshal([]byte("null"), &v); err != nil || !v.Equal(NewFromInt(7)) {
		t.Fatal("null leaves the value")
	}
	var bare Dec
	if err := json.Unmarshal([]byte("12.50"), &bare); err != nil || bare.String() != "12.5" {
		t.Fatal("bare number", err, bare)
	}
	if err := json.Unmarshal([]byte(`"x"`), &bare); err == nil {
		t.Fatal("bad text must fail")
	}
}

// Adversarial cases named in the ledger's requirements.
func TestLedgerShapes(t *testing.T) {
	cases := []struct{ price, qty, fee string }{
		{"43210.55", "123456.78901234", "0.000001"},     // large crypto quantity at 1e-8 steps
		{"0.0000000001", "9999999999.99999999", "1e-6"}, // tiny price
		{"99999.99", "100000000.00000001", "0.000001"},  // notional ~1e13
		{"0.00000123", "8123456789", "0.0005"},
	}
	for _, c := range cases {
		p, q, f := RequireFromString(c.price), RequireFromString(c.qty), RequireFromString(c.fee)
		pd, qd, fd := decimal.RequireFromString(c.price), decimal.RequireFromString(c.qty), decimal.RequireFromString(c.fee)
		notional, notionalD := p.Mul(q), pd.Mul(qd)
		same(t, "notional", notional, notionalD, c)
		same(t, "fee", notional.Mul(f).Round(8), notionalD.Mul(fd).Round(8), c)
		same(t, "inverse", NewFromInt(1).Div(p), decimal.NewFromInt(1).Div(pd), c)
		same(t, "inverse notional", q.Div(p).Round(12), qd.Div(pd).Round(12), c)
		same(t, "accumulate", notional.Add(notional).Sub(notional.Neg()), notionalD.Add(notionalD).Sub(notionalD.Neg()), c)
	}
}

func TestScanValue(t *testing.T) {
	for _, v := range []any{int64(5), float64(1.25), "3.14", []byte("-2.5"), uint64(9)} {
		var a Dec
		var b decimal.Decimal
		if err := a.Scan(v); err != nil {
			t.Fatal(err)
		}
		if err := b.Scan(v); err != nil {
			t.Fatal(err)
		}
		same(t, "scan", a, b, v)
		out, _ := a.Value()
		want, _ := b.Value()
		if out != want {
			t.Fatalf("value %v %v", out, want)
		}
	}
	var a Dec
	if a.Scan(nil) == nil {
		t.Fatal("NULL must not scan")
	}
	bin, err := NewFromInt(42).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	var c Dec
	if err := c.UnmarshalBinary(bin); err != nil || !c.Equal(NewFromInt(42)) {
		t.Fatal("binary")
	}
}

// The hot operations must not allocate while the numbers stay small.
func TestSmallArithmeticDoesNotAllocate(t *testing.T) {
	if !fast {
		t.Skip("fast paths are disabled by the dnumslow tag")
	}
	a, b := NewFromFloat(43210.55), NewFromFloat(0.001)
	c := New(123456789, -8)
	var sink Dec
	var f float64
	allocs := testing.AllocsPerRun(1000, func() {
		x := a.Mul(b)
		x = x.Add(c).Sub(b).Round(8)
		x = x.MulDivInt(3, 7, 8)
		sink = Max(x, Zero)
		f += sink.InexactFloat64()
		_ = x.Cmp(c) + int(x.Neg().Sign())
		sink = NewFromFloat(f/1e9 + 1.5)
	})
	if allocs != 0 {
		t.Fatalf("small arithmetic allocated %v times", allocs)
	}
	_ = sink
}

func BenchmarkAddMulRound(b *testing.B) {
	x, y := NewFromFloat(43210.55), NewFromFloat(0.001)
	acc := New(10000_00000000, -8)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		acc = acc.Add(x.Mul(y).Round(8))
	}
	_ = acc
}

func BenchmarkShopspringAddMulRound(b *testing.B) {
	x, y := decimal.NewFromFloat(43210.55), decimal.NewFromFloat(0.001)
	acc := decimal.New(10000_00000000, -8)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		acc = acc.Add(x.Mul(y).Round(8))
	}
	_ = acc
}
