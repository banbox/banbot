package ledger

import (
	"math"
	"math/rand"
	"testing"
)


// Both Ledger implementations follow the same rules: the same script gives the same state up to the decimal
// rounding of BookLedger (quantities in 1e-8 steps, amounts at 8 decimals).
func runLedgerScript(t *testing.T, l Ledger, seed int64, apr float64, spot int32) LedgerState {
	t.Helper()
	switch v := l.(type) {
	case *Sleeve:
		v.SetFundingApr(apr)
		v.SetSpotSIDs(spot)
	case *BookLedger:
		v.SetFundingApr(apr)
		v.SetSpotSIDs(spot)
	}
	rng := rand.New(rand.NewSource(seed))
	const hour = int64(3600_000)
	px := map[int32]float64{1: 100, 2: 50, 3: 20}
	for step := int64(1); step <= 80; step++ {
		now := step * hour
		for sid := int32(1); sid <= 3; sid++ {
			if rng.Intn(9) == 0 {
				continue // a missing bar
			}
			px[sid] *= 1 + (rng.Float64()-.5)*0.02
			if err := l.Mark(sid, Quote{AtMS: now, AvailableAt: now, Price: px[sid]}, now); err != nil {
				t.Fatal(err)
			}
		}
		if step%7 == 0 {
			for sid := int32(1); sid <= 3; sid++ {
				target := math.Round((rng.Float64()-.4)*40) / 10
				if sid == spot && target < 0 {
					target = -target
				}
				qq := Quote{AtMS: now, AvailableAt: now, Price: px[sid]}
				if err := l.Trade(sid, target, qq, 0.0004, 0.0002); err != nil {
					t.Fatal(err)
				}
			}
		}
		if step%8 == 0 {
			if err := l.Funding(FundingObservation{ID: "f" + string(rune('a'+step)), SID: 1, AtMS: now, AvailableAt: now, Rate: 0.0001}, now); err != nil {
				t.Fatal(err)
			}
		}
	}
	return l.State()
}


func TestLedgerImplementationsAgree(t *testing.T) {
	for _, apr := range []float64{0, 12} {
		for seed := int64(1); seed <= 6; seed++ {
			s, err := NewSleeve(100_000)
			if err != nil {
				t.Fatal(err)
			}
			b, err := NewBookLedger(100_000)
			if err != nil {
				t.Fatal(err)
			}
			a, c := runLedgerScript(t, s, seed, apr, 3), runLedgerScript(t, b, seed, apr, 3)
			near := func(name string, x, y float64) {
				if math.Abs(x-y) > 1e-3*(1+math.Abs(x)*1e-4) {
					t.Fatalf("apr %v seed %d %s: sleeve %v book %v", apr, seed, name, x, y)
				}
			}
			// cash is not compared: BookLedger keeps contract notional out of cash (settled by PnL), Sleeve in it
			near("nav", a.NAV, c.NAV)
			near("fees", a.Fees, c.Fees)
			near("slippage", a.Slippage, c.Slippage)
			near("funding", a.Funding, c.Funding)
			near("turnover", a.Turnover, c.Turnover)
			if len(a.Quantities) != len(c.Quantities) {
				t.Fatalf("quantities %v vs %v", a.Quantities, c.Quantities)
			}
			for sid, q := range a.Quantities {
				if math.Abs(q-c.Quantities[sid]) > 1e-8 {
					t.Fatalf("qty %d: %v vs %v", sid, q, c.Quantities[sid])
				}
			}
			if apr > 0 && a.Funding == 0 {
				t.Fatalf("seed %d: funding approximation never charged", seed)
			}
		}
	}
}


func TestLedgerLiquidateWritesOff(t *testing.T) {
	for _, mk := range []func() Ledger{
		func() Ledger { l, _ := NewSleeve(1000); return l },
		func() Ledger { l, _ := NewBookLedger(1000); return l },
	} {
		l := mk()
		q := Quote{AtMS: 1, AvailableAt: 1, Price: 10}
		if err := l.Mark(1, q, 1); err != nil {
			t.Fatal(err)
		}
		if err := l.Trade(1, 20, q, 0, 0); err != nil {
			t.Fatal(err)
		}
		if err := l.Mark(1, Quote{AtMS: 2, AvailableAt: 2, Price: 12}, 2); err != nil {
			t.Fatal(err)
		}
		before := l.Liquidate()
		if math.Abs(before-1040) > 1e-6 {
			t.Fatalf("nav before %v", before)
		}
		if st := l.State(); st.NAV != 0 || st.Cash != 0 || len(st.Quantities) != 0 {
			t.Fatalf("after %+v", st)
		}
	}
}


func TestLedgerRules(t *testing.T) {
	if dt, ok := FundingAccrualMS(10, 100, 50, true); !ok || dt != 50 {
		t.Fatalf("billed window %v %v", dt, ok)
	}
	if _, ok := FundingAccrualMS(10, 10, 0, false); ok {
		t.Fatal("empty window must not bill")
	}
	if dt, _ := FundingAccrualMS(0, 10*MaxFundingAccrualMS, 0, false); dt != MaxFundingAccrualMS {
		t.Fatalf("cap %v", dt)
	}
	if SlipDirection(1) != 1 || SlipDirection(-1) != -1 || SlipDirection(0) != 0 || !ShortForbidden(true, -1) || ShortForbidden(false, -1) || ValidCosts(0, 1) || !ValidCosts(0, 0.5) {
		t.Fatal("rule predicates")
	}
}
