package rule_test

import (
	"math"
	"testing"

	. "github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
)

// The short option margin: premium + max(rate x underlying - OTM amount, floor x underlying (call) or strike (put)).
// Hand-computed with the 20% / 10% equity option parameters.
func TestOptionMarginPerUnit(t *testing.T) {
	m := OptionMargin{Rate: 0.2, Floor: 0.1}
	cases := []struct {
		name                        string
		call                        bool
		premium, underlying, strike float64
		want                        float64
	}{
		// call, S=100 K=105 (OTM 5): 20-5=15 beats the floor 10 -> 2 + 15
		{"call otm", true, 2, 100, 105, 17},
		// call, S=100 K=130 (OTM 30): 20-30=-10, floor 10 -> 0.5 + 10
		{"call far otm hits floor", true, 0.5, 100, 130, 10.5},
		// call ITM, S=100 K=90: no OTM amount: 20 -> 11 + 20
		{"call itm", true, 11, 100, 90, 31},
		// put, S=100 K=95 (OTM 5): 15 vs floor 0.1*95=9.5 -> 1.5 + 15
		{"put otm", false, 1.5, 100, 95, 16.5},
		// put, S=100 K=60 (OTM 40): -20 -> floor 0.1*60 = 6 -> 0.1 + 6
		{"put far otm uses the strike for the floor", false, 0.1, 100, 60, 6.1},
		// put ITM, S=80 K=100: 16 vs floor 10 -> 21 + 16
		{"put itm", false, 21, 80, 100, 37},
	}
	for _, c := range cases {
		if got := m.PerUnit(c.call, c.premium, c.underlying, c.strike); math.Abs(got-c.want) > 1e-9 {
			t.Errorf("%s: got %v want %v", c.name, got, c.want)
		}
	}
	if (OptionMargin{}).Known() || !m.Known() {
		t.Error("Known follows the rate")
	}
	if got := m.PerUnit(true, -1, -5, -3); got != 0 {
		t.Errorf("negative inputs count as zero: %v", got)
	}
}

func TestOptionProfileData(t *testing.T) {
	r, err := profile.NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	us, err := r.Resolve("us_stock", &Spec{Symbol: "AAPL260116C00200000", Scope: "XNAS", Asset: "stock", Kind: KindOption, Multiplier: 100, Tick: 0.01, QtyStep: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !us.ShortAllowed() || us.Margin().Option != (OptionMargin{Rate: 0.2, Floor: 0.1}) || us.Settlement().ExercisePolicy != "auto_close" {
		t.Errorf("us option profile: short=%v margin=%+v settle=%+v", us.ShortAllowed(), us.Margin().Option, us.Settlement())
	}
	var contractFee bool
	for _, f := range us.Fees() {
		contractFee = contractFee || f.Name == "commission" && f.Basis == "contract"
		if f.Name == "finra_taf" && f.Basis != "contract" {
			t.Error("the per-share TAF does not apply to option contracts; the option TAF is per contract")
		}
	}
	if !contractFee {
		t.Error("option commission is per contract")
	}
	// the same profile's stock keeps its model: no option margin
	stock, err := r.Resolve("us_stock", &Spec{Symbol: "AAPL", Scope: "XNAS", Asset: "stock", Kind: KindSpot, QtyStep: 1, Tick: 0.01})
	if err != nil {
		t.Fatal(err)
	}
	if stock.Margin().Option.Known() || stock.ShortAllowed() {
		t.Error("stock rules unchanged")
	}
	// a profile without the model leaves the instrument without one: no silent zero margin
	cn, err := r.Resolve("cn_stock", &Spec{Symbol: "10005000", Scope: "XSHG", Asset: "stock", Kind: KindOption, Multiplier: 10000, Tick: 0.0001, QtyStep: 1})
	if err != nil {
		t.Fatal(err)
	}
	if cn.Margin().Option.Known() {
		t.Error("an undeclared option margin model must stay unknown")
	}
	crypto, err := r.Resolve("crypto", &Spec{Symbol: "BTC/USDT:USDT-261225-85000-C", Scope: "binance", Kind: KindOption, Multiplier: 1, Tick: 5, QtyStep: 0.01})
	if err != nil {
		t.Fatal(err)
	}
	if !crypto.Margin().Option.Known() {
		t.Error("crypto options carry the documented approximation")
	}
}

func TestSpecFactsExerciseAndAccrued(t *testing.T) {
	r, err := profile.NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	clean, err := r.Resolve("bond", &Spec{Symbol: "B1", Scope: "otc", Asset: "bond", Accrued: No, Tick: 0.001, QtyStep: 1})
	if err != nil {
		t.Fatal(err)
	}
	if clean.Settlement().Accrued {
		t.Error("a venue that quotes dirty prices overrides the profile's accrued flag")
	}
	def, err := r.Resolve("bond", &Spec{Symbol: "B2", Scope: "otc", Asset: "bond", Tick: 0.001, QtyStep: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !def.Settlement().Accrued {
		t.Error("unknown quote mode keeps the profile")
	}
	a, b := Spec{Symbol: "X", Exercise: "european"}, Spec{Symbol: "X", Exercise: "american"}
	if a.Equal(&b) {
		t.Error("exercise style is a persisted fact")
	}
	a, b = Spec{Symbol: "X", Accrued: Yes}, Spec{Symbol: "X"}
	if a.Equal(&b) {
		t.Error("accrued flag is a persisted fact")
	}
	if _, err := r.Resolve("us_stock", &Spec{Symbol: "X", Scope: "XNAS", Asset: "stock", Kind: KindOption, Tick: 0.01, QtyStep: 1,
		Override: patch(t, `{settlement: {exercise_policy: bogus}}`)}); err == nil {
		t.Error("an unknown exercise policy is an error")
	}
}
