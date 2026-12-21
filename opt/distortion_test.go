package opt

import (
	"testing"

	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/strat/engine"
)

func fptr(v float64) *float64 { return &v }

func manyOrders(n int, profit, notional float64) []DistOrder {
	out := make([]DistOrder, n)
	for i := range out {
		out[i] = DistOrder{EnterMS: int64(i) * 86_400_000, ExitMS: int64(i)*86_400_000 + 43_200_000, Profit: profit, Notional: notional, Leverage: 2}
	}
	return out
}

// coarseCase has n orders of which affected relied on an in-bar path assumption.
func coarseCase(n, affected, mainSecs int, refine bool) DistortionInput {
	return DistortionInput{Orders: manyOrders(n, 10, 1000), MainTFSecs: mainSecs, RefineTF: refine, EndMS: int64(n+10) * 86_400_000,
		TotalInvest: 1e9, SlippageBps: 5, Path: orders.PathStats{AffectedOrders: affected, ProtectExits: 1}}
}

// protectCase has n orders (n exits), of which protect left by a stop-loss / take-profit trigger, affected relied on
// an assumed in-bar path.
func protectCase(n, affected, protect int) DistortionInput {
	in := coarseCase(n, affected, 900, false)
	in.Path.Exits, in.Path.ProtectExits = n, protect
	return in
}

func codes(ws []DistortionWarning) map[string]string {
	m := map[string]string{}
	for _, w := range ws {
		m[w.Code] = w.Severity
	}
	return m
}

func TestDetectDistortions(t *testing.T) {
	week := int64(7 * 86400000)
	cases := []struct {
		name string
		in   DistortionInput
		want map[string]string // code -> severity; codes not listed must be absent
	}{
		{"clean", DistortionInput{Orders: manyOrders(300, 10, 1000), StartMS: 0, EndMS: week * 60, TotalInvest: 10000, Leverage: 2, SlippageBps: 5}, map[string]string{}},
		{"coarse 5.0% fires", coarseCase(1000, 50, 900, false), map[string]string{DistCoarseBarNoRefine: SevHigh}},
		{"coarse 5.1% fires", coarseCase(1000, 51, 900, false), map[string]string{DistCoarseBarNoRefine: SevHigh}},
		{"coarse 4.9% silent", coarseCase(1000, 49, 900, false), map[string]string{}},
		{"coarse large sample 3% silent", coarseCase(20000, 600, 900, false), map[string]string{}},
		{"coarse small sample 1 of 10 silent (below the count floor)", coarseCase(10, 1, 900, false), map[string]string{}},
		{"coarse small sample 3 of 10 fires", coarseCase(10, 3, 900, false), map[string]string{DistCoarseBarNoRefine: SevHigh}},
		{"coarse 5m main with protection exits", coarseCase(100, 6, 300, false), map[string]string{DistCoarseBarNoRefine: SevHigh}},
		{"stop-heavy strategy keeps the 5% floor (4.5% is scattered)", protectCase(851, 38, 837), map[string]string{}},
		{"refine set silences coarse", coarseCase(1000, 200, 900, true), map[string]string{}},
		{"1m main never asks for refine", coarseCase(1000, 200, 60, false), map[string]string{}},
		{"aux decision", DistortionInput{Orders: manyOrders(300, 10, 1000), EndMS: week * 60, TotalInvest: 10000, SlippageBps: 5,
			Path: orders.PathStats{DecisionStamps: 3}}, map[string]string{DistAuxTFOrderDecision: SevLow}},
		{"aux callback orders dropped", DistortionInput{Orders: manyOrders(300, 10, 1000), EndMS: week * 60, TotalInvest: 10000, SlippageBps: 5,
			AuxDropped: 4}, map[string]string{DistAuxOrderDropped: SevHigh}},
		{"adverse fallback", DistortionInput{Orders: manyOrders(300, 10, 1000), EndMS: week * 60, TotalInvest: 10000, SlippageBps: 5, AdverseTF: "5m",
			Path: orders.PathStats{AdverseFallbackBars: 3, AdverseWindows: 7}}, map[string]string{DistAdverseFallback: SevMedium}},
		{"adverse windows without fallback", DistortionInput{Orders: manyOrders(300, 10, 1000), EndMS: week * 60, TotalInvest: 10000, SlippageBps: 5, AdverseTF: "5m",
			Path: orders.PathStats{AdverseWindows: 7}}, map[string]string{}},
		{"upi artifact ratio", DistortionInput{Orders: manyOrders(300, 10, 1000), EndMS: week * 60, TotalInvest: 10000, SlippageBps: 5,
			UpiDaily: fptr(432), UpiIntrabar: fptr(20)}, map[string]string{DistUPIMetricArtifact: SevHigh}},
		{"upi sane", DistortionInput{Orders: manyOrders(300, 10, 1000), EndMS: week * 60, TotalInvest: 10000, SlippageBps: 5,
			UpiDaily: fptr(30), UpiIntrabar: fptr(20)}, map[string]string{}},
		{"equity depleted", DistortionInput{Orders: manyOrders(300, 10, 1000), EndMS: week * 60, TotalInvest: 10000, SlippageBps: 5,
			MaxDDIntraPct: 97}, map[string]string{DistEquityDepleted: SevHigh}},
		{"intrabar liquidation", DistortionInput{Orders: manyOrders(300, 10, 1000), EndMS: week * 60, TotalInvest: 10000, SlippageBps: 5,
			Liquidated: true, IntrabarLiq: true, MaxDDIntraPct: 100}, map[string]string{DistIntrabarLiquidation: SevHigh}},
		{"liquidated close-only is not intrabar", DistortionInput{Orders: manyOrders(300, 10, 1000), EndMS: week * 60, TotalInvest: 10000, SlippageBps: 5,
			Liquidated: true, MaxDDIntraPct: 100}, map[string]string{}},
		{"high turnover low edge", DistortionInput{Orders: manyOrders(600, 0.1, 1000), EndMS: week * 60, TotalInvest: 10000, SlippageBps: 5},
			map[string]string{DistHighTurnoverLowEdge: SevHigh}},
		{"capacity", DistortionInput{Orders: manyOrders(300, 10, 1000), EndMS: week * 60, TotalInvest: 10000, SlippageBps: 5,
			Path: orders.PathStats{Participation: []float64{0.001, 0.02, 0.08, 0.3}}}, map[string]string{DistCapacityVolume: SevMedium}},
		{"capacity below threshold", DistortionInput{Orders: manyOrders(300, 10, 1000), EndMS: week * 60, TotalInvest: 10000, SlippageBps: 5,
			Path: orders.PathStats{Participation: []float64{0.001, 0.02, 0.05}}}, map[string]string{}},
		{"zero slippage high frequency", DistortionInput{Orders: manyOrders(5001, 10, 10), EndMS: week * 60, TotalInvest: 1e9},
			map[string]string{DistZeroSlippage: SevMedium}},
		{"reject heavy", DistortionInput{Orders: manyOrders(100, 10, 1000), EndMS: week * 60, TotalInvest: 10000, SlippageBps: 5,
			RejectCounts: map[string]int{"insufficient_funds": 80}}, map[string]string{DistRejectHeavy: SevLow}},
		{"leverage over limit", DistortionInput{Orders: append(manyOrders(299, 10, 1000), DistOrder{Leverage: 5, Notional: 1000, ExitMS: 1}), EndMS: week * 60,
			TotalInvest: 10000, SlippageBps: 5, Leverage: 2}, map[string]string{DistLeverageOverLimit: SevMedium}},
		{"concentration", DistortionInput{Orders: append(manyOrders(10, 1, 100), DistOrder{Profit: 1000, Notional: 100, Leverage: 2, ExitMS: 5 * 86400000}),
			EndMS: week * 60, TotalInvest: 10000, SlippageBps: 5}, map[string]string{DistConcentration: SevMedium}},
		{"neg stop param", DistortionInput{Orders: manyOrders(300, 10, 1000), EndMS: week * 60, TotalInvest: 10000, SlippageBps: 5,
			ParamWarnings: []engine.ParamWarning{{Code: DistNegStopParam, Message: "StopLoss=-0.05 is negative", Count: 3}}}, map[string]string{DistNegStopParam: SevMedium}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := codes(DetectDistortions(tc.in))
			for code, sev := range tc.want {
				if got[code] != sev {
					t.Errorf("code %s severity = %q, want %q (got %v)", code, got[code], sev, got)
				}
			}
			for code := range got {
				if _, ok := tc.want[code]; !ok {
					t.Errorf("unexpected warning %s (got %v)", code, got)
				}
			}
		})
	}
}

func TestDistortionOrderAndShape(t *testing.T) {
	ws := DetectDistortions(DistortionInput{Orders: manyOrders(300, 10, 1000), EndMS: 1 << 40, TotalInvest: 10000, SlippageBps: 5, MaxDDIntraPct: 95,
		Path: orders.PathStats{DecisionStamps: 1}})
	if len(ws) != 2 || ws[0].Severity != SevHigh || ws[1].Severity != SevLow {
		t.Fatalf("want high before low: %+v", ws)
	}
	for _, w := range ws {
		if w.Message == "" || w.MessageZh == "" || w.Detail == nil {
			t.Fatalf("incomplete warning %+v", w)
		}
	}
	if got := DetectDistortions(DistortionInput{}); got == nil || len(got) != 0 {
		t.Fatalf("empty input must give an empty non-nil list, got %#v", got)
	}
}
