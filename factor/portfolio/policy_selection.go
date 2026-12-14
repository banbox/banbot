package fportfolio

import (
	"errors"
	"math"
	"sort"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/pkg/stats"
)

type rankedAsset struct {
	sid   int32
	score float64
}

func policyScores(frame fcore.Frame, universe fcore.Universe, scoreName string) []rankedAsset {
	tradable := map[int32]bool{}
	for _, sid := range universe.Tradable {
		tradable[sid] = true
	}
	var points []rankedAsset
	for _, sid := range fcore.SortedSIDs(universe.Investable) {
		n, ok := frame.Values[scoreName][sid]
		if ok && tradable[sid] && n.Validity == fcore.Valid && stats.IsFinite(n.Value) {
			points = append(points, rankedAsset{sid, n.Value})
		}
	}
	sort.Slice(points, func(i, j int) bool {
		if points[i].score != points[j].score {
			return points[i].score > points[j].score
		}
		return points[i].sid < points[j].sid
	})
	return points
}

// SelectPortfolio handles independent sides; lifecycle retention is applied by
// Propose, where accepted holdings and visible grouping evidence are available.
func SelectPortfolio(frame fcore.Frame, universe fcore.Universe, spec PortfolioSpec, c PortfolioPolicyConfig) (*TargetPortfolio, []Diagnostic, error) {
	return SelectPortfolioScore(frame, universe, spec, c, "score", nil)
}
func SelectPortfolioScore(frame fcore.Frame, universe fcore.Universe, spec PortfolioSpec, c PortfolioPolicyConfig, scoreName string, groups map[int32]string) (*TargetPortfolio, []Diagnostic, error) {
	return SelectPortfolioScoreCooldown(frame, universe, spec, c, scoreName, groups, nil)
}

func SelectPortfolioScoreCooldown(frame fcore.Frame, universe fcore.Universe, spec PortfolioSpec, c PortfolioPolicyConfig, scoreName string, groups map[int32]string, cooldown map[int32]bool) (*TargetPortfolio, []Diagnostic, error) {
	if c.Selection.MissingScores == "" {
		c.Selection.MissingScores = "skip"
	}
	if frame.SnapshotID != spec.SnapshotID || frame.PlanHash != spec.FactorPlanHash || frame.DecisionTime != spec.DecisionTime || universe.Version != spec.UniverseVersion {
		return nil, nil, errors.New("factor: selector identity mismatch")
	}
	points := policyScores(frame, universe, scoreName)
	lk, sk := selectionSideCounts(points, c)
	if len(points) == 0 {
		return nil, []Diagnostic{{"insufficient-scores", "ordinary selection skipped; missing/constant scores do not become dropout"}}, nil
	}
	if lk == 0 && sk == 0 {
		return NewTargetPortfolioWithDiagnostics(spec, map[int32]float64{}, []Diagnostic{{"exposure-scaled-zero", "side budgets scaled to zero"}})
	}
	allGatedOut := false
	if len(points) > 1 && points[0].score == points[len(points)-1].score {
		allGatedOut = selectionAllGatedOut(points[0].score, c, lk, sk)
	}
	if len(points) > 1 && points[0].score == points[len(points)-1].score && !allGatedOut || len(points) < lk+sk && c.Selection.MissingScores == "skip" {
		return nil, []Diagnostic{{"insufficient-scores", "ordinary selection skipped; missing/constant scores do not become dropout"}}, nil
	}
	if len(points) < lk+sk && c.Selection.MissingScores == "cash" {
		return NewTargetPortfolioWithDiagnostics(spec, map[int32]float64{}, []Diagnostic{{"insufficient-scores", "explicit cash selection"}})
	}
	sel := scoreSideSelector{points: points, groups: groups, cooldown: cooldown, c: &c, weights: map[int32]float64{}, used: map[int32]bool{}}
	sel.selectSide(lk, false, c.LongNotional, c.Selection.LongMinScore, nil)
	sel.selectSide(sk, true, -c.ShortNotional, nil, c.Selection.ShortMaxScore)
	p, err := NewTargetPortfolio(spec, sel.weights)
	return p, sel.diagnostics, err
}

// selectionSideCounts resolves the long/short slot counts from fixed K or quantiles and the side budgets.
func selectionSideCounts(points []rankedAsset, c PortfolioPolicyConfig) (lk, sk int) {
	lk, sk = c.Selection.LongK, c.Selection.ShortK
	if c.Selection.LongQuantile > 0 {
		lk = int(math.Ceil(float64(len(points)) * c.Selection.LongQuantile))
	}
	if c.Selection.ShortQuantile > 0 {
		sk = int(math.Ceil(float64(len(points)) * c.Selection.ShortQuantile))
	}
	if c.LongNotional == 0 {
		lk = 0
	}
	if c.ShortNotional == 0 {
		sk = 0
	}
	return lk, sk
}

// selectionAllGatedOut reports whether the constant score s fails both side gates.
func selectionAllGatedOut(s float64, c PortfolioPolicyConfig, lk, sk int) bool {
	longOut := lk == 0 || c.Selection.LongMinScore != nil && s < *c.Selection.LongMinScore
	shortOut := sk == 0 || c.Selection.ShortMaxScore != nil && s > *c.Selection.ShortMaxScore
	return longOut && shortOut
}

// scoreSideSelector accumulates the weights chosen for each side of a score selection.
type scoreSideSelector struct {
	points      []rankedAsset
	groups      map[int32]string
	cooldown    map[int32]bool
	c           *PortfolioPolicyConfig
	weights     map[int32]float64
	used        map[int32]bool
	diagnostics []Diagnostic
}

func (st *scoreSideSelector) selectSide(count int, reverse bool, budget float64, minScore, maxScore *float64) {
	c := st.c
	if count <= 0 || budget == 0 {
		return
	}
	ordered := append([]rankedAsset(nil), st.points...)
	if reverse {
		sort.Slice(ordered, func(i, j int) bool {
			if ordered[i].score != ordered[j].score {
				return ordered[i].score < ordered[j].score
			}
			return ordered[i].sid < ordered[j].sid
		})
	}
	chosen := []int32{}
	groupCount := map[string]int{}
	for i := 0; i < len(ordered) && len(chosen) < count; i++ {
		sid := ordered[i].sid
		score := ordered[i].score
		if !reverse && minScore != nil && score < *minScore {
			break
		}
		if reverse && maxScore != nil && score > *maxScore {
			break
		}
		if st.used[sid] || st.cooldown[sid] {
			continue
		}
		group := st.groups[sid]
		if cap, ok := c.Selection.GroupQuota[group]; ok && groupCount[group] >= cap {
			continue
		}
		chosen = append(chosen, sid)
		st.used[sid] = true
		groupCount[group]++
	}
	if len(chosen) > 0 {
		denom := float64(len(chosen))
		hasGate := (!reverse && minScore != nil) || (reverse && maxScore != nil)
		if c.Selection.UnfilledSlotPolicy == "cash" || (c.Selection.UnfilledSlotPolicy == "" && hasGate) {
			denom = float64(count)
		}
		w := budget / denom
		if c.Allocation.AssetCap > 0 && math.Abs(w) > c.Allocation.AssetCap {
			w = math.Copysign(c.Allocation.AssetCap, w)
		}
		for _, sid := range chosen {
			st.weights[sid] = w
		}
	}
	if len(chosen) < count {
		st.diagnostics = append(st.diagnostics, Diagnostic{"selection-underfilled", "eligible group quotas, score threshold or shortened pool cannot fill requested side count"})
	}
}
func NewTargetPortfolioWithDiagnostics(spec PortfolioSpec, weights map[int32]float64, diags []Diagnostic) (*TargetPortfolio, []Diagnostic, error) {
	p, e := NewTargetPortfolio(spec, weights)
	return p, diags, e
}

// AllocateSelected applies deterministic side budgets and visible score/risk
// data. No missing volatility is silently treated as zero risk.
func AllocateSelected(selected map[int32]float64, c PortfolioPolicyConfig, nav float64, scores, vol map[int32]float64) (map[int32]float64, error) {
	ctx := PortfolioContext{
		Spec:       PortfolioSpec{Budget: FrozenBudget{NAV: nav}},
		Volatility: vol,
	}
	return AllocateSelectedContext(selected, c, ctx, scores)
}

func mapSIDs[V any](m map[int32]V) []int32 {
	ids := make([]int32, 0, len(m))
	for sid := range m {
		ids = append(ids, sid)
	}
	return fcore.SortedSIDs(ids)
}
