package fportfolio

import (
	"encoding/json"
	"math"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
)

func TestAbsoluteScoreGateTopBottomKAndLifecyclePolicy(t *testing.T) {
	zero := 0.0

	// 1. TopBottomKGated: distinguish nil vs &0.0, partial cash slots, rescale+asset_cap, and bear-market full cash exit.
	makeSmallFixture := func(scores map[int32]float64) (fcore.Frame, fcore.Universe, PortfolioSpec) {
		u := fcore.Universe{Version: "u1", Investable: []int32{1, 2, 3, 4}, Tradable: []int32{1, 2, 3, 4}, Reference: []int32{1, 2, 3, 4}, Static: true}
		vals := map[int32]fcore.Numeric{}
		for sid, sc := range scores {
			vals[sid] = fcore.Numeric{Value: sc, Validity: fcore.Valid}
		}
		f := fcore.Frame{SnapshotID: "snap", PlanHash: "fp", DecisionTime: 1000, GridTime: 1000, Values: map[string]map[int32]fcore.Numeric{"score": vals}}
		s := PortfolioSpec{
			StrategyID: "strat", AccountID: "acc", DecisionTime: 1000, ExecutableAt: 1001, ExpireAt: 2000,
			PlanSequence: 1, SnapshotID: "snap", PlanHash: "sp", FactorPlanHash: "fp", UniverseVersion: "u1",
			Budget: FrozenBudget{Version: "b1", Currency: "USDT", NAV: 1000}, Mode: Full,
		}
		return f, u, s
	}

	// All negative scores (distinct): [-0.02, -0.05, -0.10, -0.20]
	fBear, u, s1 := makeSmallFixture(map[int32]float64{1: -0.02, 2: -0.05, 3: -0.10, 4: -0.20})
	// Omitted gate (nil) still buys top 2 least-negative coins:
	ungated, _, err := TopBottomKGated(fBear, "score", u, s1, 2, 1.0, 0, ScoreGate{LongMinScore: nil})
	if err != nil || ungated == nil || ungated.Targets()[1] != 0.5 || ungated.Targets()[2] != 0.5 {
		t.Fatalf("nil LongMinScore should remain ungated, got %v %v", ungated, err)
	}
	// Explicit LongMinScore = &0.0 exits 100% to cash (non-nil empty TargetPortfolio, EffectiveTargets zeroes previous!):
	prevSpec := s1
	prev, _ := NewTargetPortfolio(prevSpec, map[int32]float64{1: 0.5, 2: 0.5})
	s2 := s1
	s2.PlanSequence = 2
	gatedBear, _, err := TopBottomKGated(fBear, "score", u, s2, 2, 1.0, 0, ScoreGate{LongMinScore: &zero})
	if err != nil || gatedBear == nil || len(gatedBear.Targets()) != 0 {
		t.Fatalf("LongMinScore=0 on all-negative scores must emit empty cash target, got %v %v", gatedBear, err)
	}
	eff, err := gatedBear.EffectiveTargets(prev)
	if err != nil || eff[1] != 0 || eff[2] != 0 {
		t.Fatalf("empty Full target must zero prior long positions, got %v %v", eff, err)
	}

	// Constant negative scores (e.g. Where(ret > 0, ret, -1)) must ALSO exit to cash instead of skipping on constant-scores!
	fConstNeg, _, sConst := makeSmallFixture(map[int32]float64{1: -1, 2: -1, 3: -1, 4: -1})
	gatedConstNeg, _, err := TopBottomKGated(fConstNeg, "score", u, sConst, 2, 1.0, 0, ScoreGate{LongMinScore: &zero})
	if err != nil || gatedConstNeg == nil || len(gatedConstNeg.Targets()) != 0 {
		t.Fatalf("constant negative scores below gate must exit to cash, got %v %v", gatedConstNeg, err)
	}

	// Partial positive scores: 1 coin >= 0 (SID 1 = 0.0, exact boundary >= 0!), k=4, LongNotional=1.0
	fOnePos, _, sPart := makeSmallFixture(map[int32]float64{1: 0.0, 2: -0.01, 3: -0.05, 4: -0.10})
	partCash, _, err := TopBottomKGated(fOnePos, "score", u, sPart, 4, 1.0, 0, ScoreGate{LongMinScore: &zero})
	if err != nil || partCash == nil || len(partCash.Targets()) != 1 || math.Abs(partCash.Targets()[1]-0.25) > 1e-12 {
		t.Fatalf("1 of 4 slots passing >=0 should get 0.25 weight (0.75 cash), got %v %v", partCash, err)
	}
	partRescale, _, err := TopBottomKGated(fOnePos, "score", u, sPart, 4, 1.0, 0, ScoreGate{LongMinScore: &zero, UnfilledSlotPolicy: "rescale", AssetCap: 0.4})
	if err != nil || partRescale == nil || math.Abs(partRescale.Targets()[1]-0.4) > 1e-12 {
		t.Fatalf("rescale with AssetCap=0.4 should clamp single passing asset to 0.4, got %v %v", partRescale, err)
	}

	// ShortMaxScore = &0.0: only 1 coin <= 0 (SID 4 = -0.05), k=2, ShortNotional=0.8
	fShort, _, sShort := makeSmallFixture(map[int32]float64{1: 0.30, 2: 0.20, 3: 0.10, 4: -0.05})
	shortGated, _, err := TopBottomKGated(fShort, "score", u, sShort, 2, 0, 0.8, ScoreGate{ShortMaxScore: &zero})
	if err != nil || shortGated == nil || len(shortGated.Targets()) != 1 || math.Abs(shortGated.Targets()[4]+0.4) > 1e-12 {
		t.Fatalf("ShortMaxScore=0 with 1 of 2 passing should allocate -0.4, got %v %v", shortGated, err)
	}

	// 2. LifecyclePolicy path: bull -> partial -> bear (with RetainRank set!) -> liquidates to "0" without skipping.
	cfg := PortfolioPolicyConfig{
		Policy:       "lifecycle-v1",
		LongNotional: 1.0,
		Selection: SelectionConfig{
			LongK:        2,
			LongMinScore: &zero,
			RetainRank:   4, // RetainRank must NOT override LongMinScore when score < 0!
		},
	}
	policy, err := NewLifecyclePolicy(cfg)
	if err != nil {
		t.Fatal(err)
	}
	assetNames := map[int32]string{1: "A", 2: "B", 3: "C", 4: "D"}
	marks := map[int32]float64{1: 100, 2: 100, 3: 100, 4: 100}

	// Round 1 (t=1000): SID 1 (+0.2) and SID 2 (+0.1) positive -> each gets 0.5
	f1, _, sp1 := makeSmallFixture(map[int32]float64{1: 0.2, 2: 0.1, 3: -0.1, 4: -0.2})
	p1 := ProposePolicy(t, policy, PortfolioContext{
		Frame: f1, Universe: u, Spec: sp1, GridTime: 1000, BarMillis: 1000,
		Positions: map[int32]PositionEvidence{}, Marks: marks, AssetNames: assetNames, SIDMappingVersion: "sid-v1",
	}, nil)
	if p1.Target.Allocations()[1].Value != "0.5" || p1.Target.Allocations()[2].Value != "0.5" {
		t.Fatalf("round 1 expected 0.5/0.5, got %+v", p1.Target.Allocations())
	}

	// Round 2 (t=2000): only SID 1 (+0.05) >= 0; SID 2 (-0.05) drops below 0 -> SID 1 stays 0.5, SID 2 exits to 0, 0.5 cash!
	f2, _, sp2 := makeSmallFixture(map[int32]float64{1: 0.05, 2: -0.05, 3: -0.1, 4: -0.2})
	sp2.DecisionTime, sp2.ExecutableAt, sp2.ExpireAt, sp2.PlanSequence = 2000, 2001, 2999, 2
	f2.DecisionTime, f2.GridTime = 2000, 2000
	p2 := ProposePolicy(t, policy, PortfolioContext{
		Frame: f2, Universe: u, Spec: sp2, GridTime: 2000, BarMillis: 1000,
		Positions: map[int32]PositionEvidence{
			1: {Quantity: "5", FirstFillTime: 1001},
			2: {Quantity: "5", FirstFillTime: 1001},
		},
		Marks: marks, AssetNames: assetNames, SIDMappingVersion: "sid-v1",
	}, p1.NextState)
	if p2.Target.Allocations()[1].Value != "0.5" || p2.Target.Allocations()[2].Value != "0" {
		t.Fatalf("round 2 expected SID 1=0.5, SID 2=0, got %+v", p2.Target.Allocations())
	}

	// Round 3 (t=3000): ALL coins negative [-0.01, -0.05, -0.10, -0.20] -> SID 1 must ALSO exit to "0"!
	f3, _, sp3 := makeSmallFixture(map[int32]float64{1: -0.01, 2: -0.05, 3: -0.10, 4: -0.20})
	sp3.DecisionTime, sp3.ExecutableAt, sp3.ExpireAt, sp3.PlanSequence = 3000, 3001, 3999, 3
	f3.DecisionTime, f3.GridTime = 3000, 3000
	p3 := ProposePolicy(t, policy, PortfolioContext{
		Frame: f3, Universe: u, Spec: sp3, GridTime: 3000, BarMillis: 1000,
		Positions: map[int32]PositionEvidence{
			1: {Quantity: "5", FirstFillTime: 1001},
		},
		Marks: marks, AssetNames: assetNames, SIDMappingVersion: "sid-v1",
	}, p2.NextState)
	if p3.Target == nil || p3.Target.Allocations()[1].Value != "0" {
		t.Fatalf("round 3 all-negative bear market must exit SID 1 to 0, got %+v", p3.Target)
	}
}

func TestExposureScalesHelperAndConfigHashStability(t *testing.T) {
	u := fcore.Universe{Version: "u1", Reference: []int32{1, 2}, Investable: []int32{1, 2}, Tradable: []int32{1, 2}, Static: true}
	f := fcore.Frame{
		SnapshotID: "snap", PlanHash: "fp", DecisionTime: 1000, GridTime: 1000,
		Values: map[string]map[int32]fcore.Numeric{
			"score":          {1: {Value: 0.5, Validity: fcore.Valid}, 2: {Value: -0.5, Validity: fcore.Valid}},
			"exposure_scale": {1: {Value: 0.5, Validity: fcore.Valid}, 2: {Value: 0.5, Validity: fcore.Valid}},
			"long_scale":     {1: {Value: 1.5, Validity: fcore.Valid}, 2: {Value: 1.5, Validity: fcore.Valid}},   // clamped to 1.0 -> 0.5 * 1.0 = 0.5
			"short_scale":    {1: {Value: -0.2, Validity: fcore.Valid}, 2: {Value: -0.2, Validity: fcore.Valid}}, // clamped to 0.0 -> 0.5 * 0.0 = 0.0
		},
	}
	ls, ss, ok := ExposureScales(f, u)
	if !ok || math.Abs(ls-0.5) > 1e-12 || ss != 0 {
		t.Fatalf("unexpected scales: ls=%g ss=%g ok=%v", ls, ss, ok)
	}

	// All invalid scale values fall back to 1.0
	fInvalid := fcore.Frame{Values: map[string]map[int32]fcore.Numeric{
		"long_scale": {1: {Value: math.NaN(), Validity: fcore.Warmup}, 2: {Value: math.NaN(), Validity: fcore.Missing}},
	}}
	ls, ss, ok = ExposureScales(fInvalid, u)
	if !ok || ls != 1 || ss != 1 {
		t.Fatalf("all-invalid scale must default to 1.0, got ls=%g ss=%g ok=%v", ls, ss, ok)
	}

	// LifecyclePolicy ConfigHash must stay invariant across dynamic exposure changes across rounds!
	cfg := PortfolioPolicyConfig{Policy: "lifecycle-v1", LongNotional: 1.0, Selection: SelectionConfig{LongK: 1}}
	policy, err := NewLifecyclePolicy(cfg)
	if err != nil {
		t.Fatal(err)
	}
	spec1 := PortfolioSpec{
		StrategyID: "s", AccountID: "a", DecisionTime: 1000, ExecutableAt: 1001, ExpireAt: 1999,
		PlanSequence: 1, SnapshotID: "snap", PlanHash: "sp", FactorPlanHash: "fp", UniverseVersion: "u1",
		Budget: FrozenBudget{Version: "b1", Currency: "USDT", NAV: 1000}, Mode: Full,
	}
	r1 := ProposePolicy(t, policy, PortfolioContext{
		Frame: f, Universe: u, Spec: spec1, GridTime: 1000, BarMillis: 1000,
		Positions: map[int32]PositionEvidence{}, Marks: map[int32]float64{1: 100, 2: 100},
		AssetNames: map[int32]string{1: "A", 2: "B"}, SIDMappingVersion: "sid-v1",
	}, nil)
	if r1.Target.Allocations()[1].Value != "0.5" {
		t.Fatalf("round 1 scaled allocation want 0.5, got %+v", r1.Target.Allocations())
	}
	var st1 LifecycleState
	_ = json.Unmarshal(r1.NextState, &st1)

	// Round 2: exposure_scale drops to 0.0 -> must succeed with same checkpoint ConfigHash and flatten SID 1 to "0"!
	f2 := fcore.CloneFrame(f)
	f2.DecisionTime, f2.GridTime = 2000, 2000
	f2.Values["exposure_scale"] = map[int32]fcore.Numeric{1: {Value: 0, Validity: fcore.Valid}, 2: {Value: 0, Validity: fcore.Valid}}
	spec2 := spec1
	spec2.DecisionTime, spec2.ExecutableAt, spec2.ExpireAt, spec2.PlanSequence = 2000, 2001, 2999, 2
	r2 := ProposePolicy(t, policy, PortfolioContext{
		Frame: f2, Universe: u, Spec: spec2, GridTime: 2000, BarMillis: 1000,
		Positions: map[int32]PositionEvidence{1: {Quantity: "5", FirstFillTime: 1001}},
		Marks:     map[int32]float64{1: 100, 2: 100}, AssetNames: map[int32]string{1: "A", 2: "B"}, SIDMappingVersion: "sid-v1",
	}, r1.NextState)
	var st2 LifecycleState
	_ = json.Unmarshal(r2.NextState, &st2)
	if st1.ConfigHash != st2.ConfigHash || r2.Target.Allocations()[1].Value != "0" {
		t.Fatalf("round 2 ConfigHash or zero-scale exit failed: %s vs %s, target=%+v", st1.ConfigHash, st2.ConfigHash, r2.Target.Allocations())
	}
}
