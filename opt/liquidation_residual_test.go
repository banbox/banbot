package opt

import (
	"encoding/json"
	"strings"
	"testing"
)

// The liquidation contract clamps totProfit to -TotalInvest; liquidationResidual is the part of the order list's
// result the clamp hides (positive: value left after the forced close, negative: below zero).
func TestLiquidationResidual(t *testing.T) {
	for _, c := range []struct{ orders, want float64 }{{-5019.18, 4980.82}, {-10539.3, -539.3}, {-10000, 0}} {
		r := NewBTResult()
		r.TotalInvest = 10000
		r.clampLiquidatedProfit(c.orders)
		if r.TotProfit != -10000 || r.TotProfitPct != -100 {
			t.Fatalf("clamp: %v %v", r.TotProfit, r.TotProfitPct)
		}
		if r.LiquidationResidual == nil || *r.LiquidationResidual-c.want > 1e-6 || c.want-*r.LiquidationResidual > 1e-6 {
			t.Fatalf("orders %v: residual %v, want %v", c.orders, r.LiquidationResidual, c.want)
		}
		raw, _ := json.Marshal(r)
		if !strings.Contains(string(raw), `"liquidationResidual":`) {
			t.Fatalf("detail json lacks liquidationResidual")
		}
	}
	raw, _ := json.Marshal(NewBTResult())
	if strings.Contains(string(raw), "liquidationResidual") {
		t.Fatalf("a run that was not liquidated must not carry liquidationResidual")
	}
}
