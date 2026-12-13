package fportfolio

import (
	"math"
	"slices"
	"strings"
	"testing"
)

func TestPolicyStageRegistries(t *testing.T) {
	for _, name := range []string{"equal", "score", "inverse-volatility", "vol-target", "fixed-notional", "erc", "hrp", "min-variance", "mean-variance"} {
		if _, ok := allocators.Lookup(name); !ok {
			t.Errorf("allocator %q not registered", name)
		}
	}
	for _, name := range []string{"direct", "target-step", "linear-exit", "geometric"} {
		if _, ok := transitions.Lookup(name); !ok {
			t.Errorf("transition %q not registered", name)
		}
	}
	if _, ok := cohortProposers.Lookup("cohort"); !ok {
		t.Error("cohort proposer not registered")
	}
	if got := stopRules.Keys(); !slices.Equal(got, []string{"stop-loss", "trailing-stop"}) {
		t.Errorf("stop rule order = %v", got)
	}
	wantConstraints := []string{"visible-inputs", "asset-cap", "side-budget", "group-cap", "net-beta-cap", "capital-limit", "turnover"}
	if got := constraints.Keys(); !slices.Equal(got, wantConstraints) {
		t.Errorf("constraint order = %v", got)
	}
	for _, name := range []string{"score", "ideal"} {
		if _, ok := selectors.Lookup(name); !ok {
			t.Errorf("selector %q not registered", name)
		}
	}
}

func TestLookupAllocatorAliasesAndUnknown(t *testing.T) {
	for in, want := range map[string]string{"": "equal", "risk-parity": "erc", "hrp": "hrp"} {
		if _, name, err := lookupAllocator(in); err != nil || name != want {
			t.Errorf("lookupAllocator(%q) = %q, %v; want %q", in, name, err, want)
		}
	}
	if _, _, err := lookupAllocator("bogus"); err == nil || !strings.Contains(err.Error(), "bogus") {
		t.Errorf("unknown allocator error = %v", err)
	}
	cfg := PortfolioPolicyConfig{LongNotional: 1, Allocation: AllocationConfig{Method: "bogus"}}
	if _, err := AllocateSelectedContext(map[int32]float64{1: .5}, cfg, PortfolioContext{}, nil); err == nil {
		t.Error("AllocateSelectedContext accepted unknown method")
	}
}

func TestProportionalAllocators(t *testing.T) {
	chosen := []int32{1, 2}
	req := SideRequest{Chosen: chosen, Sign: 1, Budget: 1, Scores: map[int32]float64{1: 3, 2: 1},
		Ctx: PortfolioContext{Volatility: map[int32]float64{1: 1, 2: 3}}}
	equal, _, _ := lookupAllocator("equal")
	if got, _ := equal.AllocateSide(req); got[0] != .5 || got[1] != .5 {
		t.Errorf("equal = %v", got)
	}
	score, _, _ := lookupAllocator("score")
	if got, _ := score.AllocateSide(req); math.Abs(got[0]-.75) > 1e-12 || math.Abs(got[1]-.25) > 1e-12 {
		t.Errorf("score = %v", got)
	}
	inv, _, _ := lookupAllocator("inverse-volatility")
	if got, _ := inv.AllocateSide(req); math.Abs(got[0]-.75) > 1e-12 {
		t.Errorf("inverse-volatility = %v", got)
	}
	req.Ctx.Volatility[2] = 0
	if _, err := inv.AllocateSide(req); err == nil {
		t.Error("zero volatility must fail without fallback")
	}
	req.Ctx.AutoVolatilityFallback = true
	if got, err := inv.AllocateSide(req); err != nil || got[0] != .5 {
		t.Errorf("fallback equal = %v, %v", got, err)
	}
	req.Config.VolTarget = .1
	vt, _, _ := lookupAllocator("vol-target")
	if got, _ := vt.AllocateSide(req); got[0] != .5 {
		t.Errorf("vol-target fallback must not cap: %v", got)
	}
}

func TestStopRulesShortAndLong(t *testing.T) {
	long := StopView{SID: 1, Life: &AssetLifecycle{Direction: 1, EntryPrice: 100, PeakPrice: 120}, Holding: HoldingRule{StopLossPct: .1, TrailingStopPct: .2}, Price: 89}
	if code, _ := stopRules.Get("stop-loss").Check(long); code != "stop-loss-exit" {
		t.Errorf("long stop-loss = %q", code)
	}
	long.Price = 95
	if code, _ := stopRules.Get("stop-loss").Check(long); code != "" {
		t.Errorf("long stop-loss fired at 95: %q", code)
	}
	long.Price = 95
	if code, _ := stopRules.Get("trailing-stop").Check(long); code != "trailing-stop-exit" {
		t.Errorf("long trailing = %q", code)
	}
	short := StopView{SID: 2, Life: &AssetLifecycle{Direction: -1, EntryPrice: 100, PeakPrice: 80}, Holding: HoldingRule{StopLossPct: .1, TrailingStopPct: .2}, Price: 111}
	if code, _ := stopRules.Get("stop-loss").Check(short); code != "stop-loss-exit" {
		t.Errorf("short stop-loss = %q", code)
	}
	if code, _ := stopRules.Get("trailing-stop").Check(short); code != "trailing-stop-exit" {
		t.Errorf("short trailing = %q", code)
	}
}

func TestConstraintScaleAndSideBudget(t *testing.T) {
	r := &lifeRound{c: PortfolioContext{Spec: PortfolioSpec{Budget: FrozenBudget{NAV: 100}}}, s: LifecycleState{Assets: map[int32]*AssetLifecycle{}}}
	targets := map[int32]Allocation{1: {NAVFraction, "0.5"}, 2: {NAVFraction, "0.5"}, 3: {NAVFraction, "-0.1"}}
	cfg := PortfolioPolicyConfig{LongNotional: .5, ShortNotional: .5}
	if err := r.runConstraints(cfg, targets, map[int32]bool{}); err != nil {
		t.Fatal(err)
	}
	if targets[1].Value != "0.25" || targets[2].Value != "0.25" || targets[3].Value != "-0.1" {
		t.Errorf("targets = %v", targets)
	}
	if len(r.reasons) != 1 || r.reasons[0].Code != "constraint-scale" {
		t.Errorf("reasons = %v", r.reasons)
	}
}

func TestTransitionDirectRetire(t *testing.T) {
	r := &lifeRound{targets: map[int32]Allocation{}}
	a := &AssetLifecycle{Direction: 1, Last: Allocation{NAVFraction, "0.2"}}
	direct, _ := transitions.Lookup("direct")
	if err := direct.Retire(r, 7, a, PositionEvidence{}); err != nil {
		t.Fatal(err)
	}
	if !a.Exiting || r.targets[7] != (Allocation{AbsoluteQuantity, "0"}) {
		t.Errorf("direct retire: %+v %v", a, r.targets)
	}
}

func TestSelectorNameAndUnknownTransition(t *testing.T) {
	if selectorName(&PortfolioContext{}) != "score" || selectorName(&PortfolioContext{Ideal: &TargetPortfolio{}}) != "ideal" {
		t.Error("selectorName")
	}
	r := &lifeRound{p: &LifecyclePolicy{config: PortfolioPolicyConfig{Transition: TransitionConfig{Mode: "bogus"}}}}
	if _, err := r.transition(); err == nil {
		t.Error("unknown transition accepted")
	}
	risk := &lifeRound{c: PortfolioContext{RiskOnly: true}}
	if d, valid, _, err := risk.selectIdeal(); err != nil || valid || len(d) != 0 {
		t.Errorf("risk-only selection = %v %v %v", d, valid, err)
	}
}
