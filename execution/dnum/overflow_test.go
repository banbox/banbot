package dnum

import (
	"encoding/json"
	"errors"
	"math/big"
	"testing"
	"unsafe"

	"github.com/shopspring/decimal"
)

// max127 is 2^127-1, the largest coefficient; over127 is 2^127.
var (
	max127  = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 127), big.NewInt(1))
	over127 = new(big.Int).Lsh(big.NewInt(1), 127)
)

func big127(b *big.Int, e int32) Dec { return FromDecimal(decimal.NewFromBigInt(b, e)) }

func wantOverflow(t *testing.T, what string, f func() Dec) {
	t.Helper()
	d, p := capture(f)
	if p != ErrOverflow {
		t.Fatalf("%s: want panic ErrOverflow, got %v (result %s)", what, p, d)
	}
}

func wantFit(t *testing.T, what string, f func() Dec, want decimal.Decimal) {
	t.Helper()
	d, p := capture(f)
	if p != nil {
		t.Fatalf("%s: unexpected panic %v", what, p)
	}
	sameDec(t, what, d, want)
}

func TestDecHasNoPointer(t *testing.T) {
	if got := unsafe.Sizeof(Dec{}); got != 24 {
		t.Fatalf("Dec is %d bytes", got)
	}
	// a pointer-free type is not scanned by the GC; reflect-free check: the zero value is comparable
	var a, b Dec
	if a != b {
		t.Fatal("zero values differ")
	}
}

func TestInt128Boundary(t *testing.T) {
	neg := new(big.Int).Neg(max127)
	for _, e := range []int32{-20, 0, 7} {
		for _, c := range []*big.Int{max127, neg} {
			d := big127(c, e)
			if d.IsSmall() || d.Sign() != c.Sign() || d.Coefficient().Cmp(c) != 0 || d.Exponent() != e {
				t.Fatalf("limit %s e%d round trip: %s", c, e, d)
			}
			if d.Neg().Neg() != d || d.Abs().Sign() != 1 || d.Neg().Sign() != -c.Sign() {
				t.Fatalf("neg/abs of %s", c)
			}
			if !d.Decimal().Equal(decimal.NewFromBigInt(c, e)) {
				t.Fatalf("decimal of %s", c)
			}
		}
		wantOverflow(t, "FromDecimal 2^127", func() Dec { return big127(over127, e) })
		wantOverflow(t, "FromDecimal -2^127", func() Dec { return big127(new(big.Int).Neg(over127), e) })
	}
	// 10^38 (127 bits) and 10^39 (130 bits) with trailing zeros: the latter is squeezed, not rejected
	p38 := new(big.Int).Exp(big.NewInt(10), big.NewInt(38), nil)
	p39 := new(big.Int).Exp(big.NewInt(10), big.NewInt(39), nil)
	if d := big127(p38, 0); d.Exponent() != 0 || d.Coefficient().Cmp(p38) != 0 {
		t.Fatal("10^38")
	}
	if d := big127(p39, 0); d.Exponent() != 1 || d.Coefficient().Cmp(p38) != 0 {
		t.Fatalf("10^39 squeezed: %s e%d", d.Coefficient(), d.Exponent())
	}
	// not a multiple of ten: cannot be squeezed
	wantOverflow(t, "10^39+1", func() Dec { return big127(new(big.Int).Add(p39, big.NewInt(1)), 0) })
}

func TestInt64SeamIsCanonical(t *testing.T) {
	for _, c := range []*big.Int{
		big.NewInt(9223372036854775807), new(big.Int).Add(big.NewInt(9223372036854775807), big.NewInt(1)),
		big.NewInt(-9223372036854775808), new(big.Int).Sub(big.NewInt(-9223372036854775808), big.NewInt(1)),
	} {
		d := big127(c, -3)
		if d.Coefficient().Cmp(c) != 0 || d != big127(c, -3) {
			t.Fatalf("seam %s", c)
		}
		if d.Neg().Coefficient().Cmp(new(big.Int).Neg(c)) != 0 || d.Neg().Neg() != d {
			t.Fatalf("seam neg %s", c)
		}
	}
	if !New(-9223372036854775808, 0).Neg().Equal(big127(new(big.Int).Lsh(big.NewInt(1), 63), 0)) {
		t.Fatal("-MinInt64")
	}
}

func TestOverflowTable(t *testing.T) {
	big10 := func(n int64) *big.Int { return new(big.Int).Exp(big.NewInt(10), big.NewInt(n), nil) }
	p19, p20, p19n := big127(big10(19), 0), big127(big10(20), 0), big127(big10(19), 0).Neg()
	max := big127(max127, 0)
	one := NewFromInt(1)
	two := NewFromInt(2)
	_ = p19n

	// Add / Sub: just inside and just outside
	wantFit(t, "max+0", func() Dec { return max.Add(Zero) }, decimal.NewFromBigInt(max127, 0))
	wantFit(t, "max-1+1", func() Dec { return max.Sub(one).Add(one) }, decimal.NewFromBigInt(max127, 0))
	wantOverflow(t, "max+1", func() Dec { return max.Add(one) })
	wantOverflow(t, "-max-2", func() Dec { return max.Neg().Sub(two) })
	wantOverflow(t, "exponent gap", func() Dec { return big127(big10(30), 0).Add(New(1, -30)) })
	wantFit(t, "exponent gap fits", func() Dec { return big127(big10(30), 0).Add(New(1, -8)) }, decimal.NewFromBigInt(new(big.Int).Add(new(big.Int).Mul(big10(30), big10(8)), big.NewInt(1)), -8))

	// Mul
	wantFit(t, "1e19*1e19", func() Dec { return p19.Mul(p19) }, decimal.NewFromBigInt(big10(38), 0))
	wantFit(t, "1e19*1e20 squeezed", func() Dec { return p19.Mul(p20) }, decimal.NewFromBigInt(big10(38), 1))
	wantFit(t, "max*1", func() Dec { return max.Mul(one) }, decimal.NewFromBigInt(max127, 0))
	wantOverflow(t, "max*2", func() Dec { return max.Mul(two) })
	wantOverflow(t, "(1e19+1)^2*1001", func() Dec { x := p19.Add(one); return x.Mul(x).Mul(NewFromInt(1001)) })

	// Div / DivRound / QuoRem: the quotient or remainder must fit
	wantFit(t, "max/1", func() Dec { return max.DivRound(one, 0) }, decimal.NewFromBigInt(max127, 0))
	wantOverflow(t, "max/0.5", func() Dec { return max.DivRound(New(5, -1), 0) })
	wantOverflow(t, "max.Div(3) (16 decimals)", func() Dec { return max.Div(NewFromInt(3)) })
	wantFit(t, "max.Div(1) squeezes the zeros", func() Dec { return max.Div(one) }, decimal.NewFromBigInt(max127, 0))
	wantFit(t, "big/3", func() Dec { return big127(big10(30), 0).DivRound(NewFromInt(3), 5) }, decimal.NewFromBigInt(big10(30), 0).DivRound(decimal.NewFromInt(3), 5))
	wantOverflow(t, "quo overflow", func() Dec { q, _ := max.QuoRem(NewFromInt(3), 2); return q })
	wantFit(t, "quo fits", func() Dec { q, _ := max.QuoRem(NewFromInt(7), 0); return q }, decimal.NewFromBigInt(new(big.Int).Div(max127, big.NewInt(7)), 0))
	wantFit(t, "rem fits", func() Dec { _, r := max.QuoRem(NewFromInt(7), 0); return r }, decimal.NewFromBigInt(new(big.Int).Rem(max127, big.NewInt(7)), 0))
	wantOverflow(t, "muldivint", func() Dec { return max.MulDivInt(1, 3, 3) })
	wantFit(t, "muldivint big intermediate", func() Dec { return max.MulDivInt(1000, 1000, 0) }, decimal.NewFromBigInt(max127, 0))

	// rounding scales up: Round never changes the coefficient beyond what it needs
	wantFit(t, "round same", func() Dec { return max.Round(0) }, decimal.NewFromBigInt(max127, 0))
	wantFit(t, "round scale up squeezes", func() Dec { return big127(big10(30), 0).Round(10) }, decimal.NewFromBigInt(big10(38), -8))
	wantFit(t, "shift", func() Dec { return max.Shift(5) }, decimal.NewFromBigInt(max127, 5))

	// the value of ErrOverflow
	if !errors.Is(ErrOverflow, ErrOverflow) || ErrOverflow.Error() == "" {
		t.Fatal("ErrOverflow")
	}
	if _, ok := ErrOverflow.(OverflowError); !ok {
		t.Fatal("ErrOverflow type")
	}
}

func TestOverflowParseAndJSON(t *testing.T) {
	in := max127.String()
	out := over127.String()
	if d, err := NewFromString(in); err != nil || d.Coefficient().Cmp(max127) != 0 {
		t.Fatalf("parse max: %v", err)
	}
	if d, err := NewFromString("-" + in + "e-10"); err != nil || d.Exponent() != -10 || d.Sign() != -1 {
		t.Fatalf("parse -max: %v", err)
	}
	if _, err := NewFromString(out); !errors.Is(err, ErrOverflow) {
		t.Fatalf("parse 2^127: %v", err)
	}
	if _, err := NewFromString("1" + "0000000000000000000000000000000000000000" + "1"); !errors.Is(err, ErrOverflow) {
		t.Fatalf("parse 42 digits: %v", err)
	}
	// trailing zeros are squeezed, not rejected
	if d, err := NewFromString("1" + "000000000000000000000000000000000000000000"); err != nil || d.Coefficient().BitLen() > 127 || !d.Decimal().Equal(decimal.RequireFromString("1e42")) {
		t.Fatalf("parse 1e42: %v %s", err, d)
	}
	func() {
		defer func() {
			if recover() != ErrOverflow {
				t.Fatal("RequireFromString must panic with ErrOverflow")
			}
		}()
		RequireFromString(out)
	}()

	var d Dec
	if err := json.Unmarshal([]byte(`"`+in+`"`), &d); err != nil || d.Coefficient().Cmp(max127) != 0 {
		t.Fatalf("json max: %v", err)
	}
	raw, err := json.Marshal(d)
	if err != nil || string(raw) != `"`+in+`"` {
		t.Fatalf("json marshal max: %s %v", raw, err)
	}
	var d2 Dec
	if err := json.Unmarshal([]byte(`"`+out+`"`), &d2); !errors.Is(err, ErrOverflow) && (err == nil || !contains(err.Error(), ErrOverflow.Error())) {
		t.Fatalf("json 2^127: %v", err)
	}
	if err := d2.UnmarshalText([]byte(out)); err == nil {
		t.Fatal("text 2^127")
	}
	if err := d2.Scan(out); err == nil {
		t.Fatal("scan 2^127")
	}
	bin, _ := decimal.NewFromBigInt(over127, 0).MarshalBinary()
	if err := d2.UnmarshalBinary(bin); !errors.Is(err, ErrOverflow) {
		t.Fatalf("binary 2^127: %v", err)
	}
	bin, _ = d.MarshalBinary()
	var d3 Dec
	if err := d3.UnmarshalBinary(bin); err != nil || d3 != d {
		t.Fatalf("binary max: %v", err)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
