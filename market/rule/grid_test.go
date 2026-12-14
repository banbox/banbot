package rule_test

import (
	"math/big"
	"testing"

	. "github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
)

func TestFineStepCallers(t *testing.T) {
	spec := usStock
	spec.Lot, spec.QtyStep, spec.Fractional, spec.MinQty, spec.Tick = 1, 1e-9, true, 1e-9, 0.01
	us := resolve(t, "us_stock", spec)
	for _, q := range []float64{1.2345, 0.3, 123456.789, 1e-9, 0.123456789, 4.35} {
		if got, why := us.RoundQty(true, q, 0); got != q || why != OK {
			t.Errorf("open %v = %v (%v)", q, got, why)
		}
		if got, why := us.RoundQty(false, q, 1e6); got != q || why != OK {
			t.Errorf("reduce %v = %v (%v)", q, got, why)
		}
	}
	if got, why := us.RoundQty(true, 1.23456789049, 0); got != 1.23456789 || why != OK {
		t.Errorf("open 1.23456789049 = %v (%v), want 1.23456789", got, why)
	}
	// Below the minimum quantity even though the minimum is as small as the old absolute epsilon.
	spec.MinQty = 5e-9
	if got, why := resolve(t, "us_stock", spec).RoundQty(true, 2e-9, 0); got != 0 || why != BelowMinQty {
		t.Errorf("open 2e-9 with min 5e-9 = %v (%v), want BelowMinQty", got, why)
	}
	// cost / price lands a hair under the grid point: 37.035 / 30 = 1.2344999999999997.
	if got, why := us.QtyFromCost(Buy, 37.035, 30, 0); got != 1.2345 || why != OK {
		t.Errorf("QtyFromCost(37.035, 30) = %v (%v), want 1.2345", got, why)
	}
	for _, c := range []struct {
		price float64
		side  Side
		want  float64
	}{{123456.789, Buy, 123456.78}, {123456.789, Sell, 123456.79}, {123456.78, Sell, 123456.78}, {123456.79, Buy, 123456.79}, {4.35, Buy, 4.35}, {4.35, Sell, 4.35}, {0.07, Sell, 0.07}} {
		if got, why := us.RoundPrice(c.price, c.side); got != c.want || why != OK {
			t.Errorf("RoundPrice(%v, %v) = %v (%v), want %v", c.price, c.side, got, why, c.want)
		}
	}
}

func TestFeeRoundLargeAmount(t *testing.T) {
	cases := []struct {
		mode           string
		rate, notional float64
		want           float64
	}{
		{"up", 0.001, 12345678900, 12345678.9},  // ×100 = 1234567890.0000000373
		{"up", 0.00002, 2.1e10, 420000},         // ×100 = 42000000.00000001
		{"up", 0.001, 12345678901, 12345678.91}, // a real fraction of a cent still rounds up
		{"down", 0.001, 12345678900, 12345678.9},
		{"down", 0.001, 12345678909, 12345678.9},
		{"nearest", 0.001, 12345678905, 12345678.91}, // half a cent rounds away from zero
		{"nearest", 0.001, 12345678904, 12345678.9},
		{"nearest", 0.01, 100.5, 1.01}, // 1.005 × 100 = 100.49999999999999
	}
	for _, c := range cases {
		r := NewEmptyResolver()
		if err := profile.Load(r, []byte("name: p\ndefault:\n  fees: [{name: a, rate: "+big.NewFloat(c.rate).Text('f', 8)+", round: 2, round_mode: "+c.mode+"}]")); err != nil {
			t.Fatal(err)
		}
		rs, err := r.Resolve("p", &Spec{Symbol: "S", Base: "B", Quote: "Q", Settle: "Q"})
		if err != nil {
			t.Fatal(err)
		}
		if got := rs.Fee(Fill{Side: Buy, Price: c.notional, Qty: 1}, nil).Total; got != c.want {
			t.Errorf("%s: fee of %v at %v = %v, want %v", c.mode, c.notional, c.rate, got, c.want)
		}
	}
}

func TestLotMultipleOfFineStep(t *testing.T) {
	spec := hkStock
	spec.Lot, spec.QtyStep = 1, 1e-9
	if _, err := newResolver(t).Resolve("hk_stock", &spec); err != nil {
		t.Errorf("lot 1 on a 1e-9 step: %v", err)
	}
	spec.Lot, spec.QtyStep = 1000, 1e-9
	if _, err := newResolver(t).Resolve("hk_stock", &spec); err != nil {
		t.Errorf("lot 1000 on a 1e-9 step: %v", err)
	}
	spec.Lot, spec.QtyStep = 100, 30
	if _, err := newResolver(t).Resolve("hk_stock", &spec); err == nil {
		t.Error("lot 100 on a step of 30 must be rejected")
	}
}
