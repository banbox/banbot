package fportfolio

import (
	"fmt"
	"slices"
	"sort"

	"github.com/banbox/banbot/internal/registry"
)

// Selector chooses the ideal target weights of a round. valid=false means the lifeRound has no usable
// selection (insufficient scores): held assets are protected instead of rebalanced.
type Selector interface {
	Select(r *lifeRound) (ideal *TargetPortfolio, diags []Diagnostic, err error)
}

// selectors maps selector names to implementations: "score" ranks the frame's score column,
// "ideal" adopts the caller-supplied PortfolioContext.Ideal target.
var selectors = registry.New[string, Selector]("factor.policy.selector")

type scoreSelector struct{}

func (scoreSelector) Select(r *lifeRound) (*TargetPortfolio, []Diagnostic, error) {
	c := &r.c
	return SelectPortfolioScoreCooldown(c.Frame, c.Universe, c.Spec, r.cfg, c.ScoreName, c.Groups, r.cooldown)
}

type idealSelector struct{}

func (idealSelector) Select(r *lifeRound) (*TargetPortfolio, []Diagnostic, error) {
	return r.c.Ideal, nil, nil
}

func init() {
	selectors.MustRegister("score", scoreSelector{})
	selectors.MustRegister("ideal", idealSelector{})
}

// selectorName picks the selector of a round: an externally supplied ideal wins over score ranking.
func selectorName(c *PortfolioContext) string {
	if c.Ideal != nil {
		return "ideal"
	}
	return "score"
}

// selectIdeal runs the round's selector (no-op for risk-only rounds) and returns the desired
// weights, whether the selection is usable and the selector diagnostics.
func (r *lifeRound) selectIdeal() (desired map[int32]float64, valid bool, diags []Diagnostic, err error) {
	if r.c.RiskOnly {
		return map[int32]float64{}, false, nil, nil
	}
	name := selectorName(&r.c)
	sel, ok := selectors.Lookup(name)
	if !ok {
		return nil, false, nil, fmt.Errorf("factor: unknown selector %q", name)
	}
	ideal, diags, err := sel.Select(r)
	if err != nil {
		return nil, false, nil, err
	}
	if ideal == nil {
		return map[int32]float64{}, false, diags, nil
	}
	return ideal.Targets(), true, diags, nil
}

// frameScores maps SID to its visible score for the round's score column.
func (r *lifeRound) frameScores() map[int32]float64 {
	scores := map[int32]float64{}
	for _, v := range policyScores(r.c.Frame, r.c.Universe, r.c.ScoreName) {
		scores[v.sid] = v.score
	}
	return scores
}

// allocateDesired runs the Allocator over the selection, applies rank retention and re-allocates
// when retention changed the chosen set of a non-equal-weight method.
func (r *lifeRound) allocateDesired() error {
	r.scores = r.frameScores()
	var err error
	if !r.c.PreserveIdealWeights {
		if r.desired, err = AllocateSelectedContext(r.desired, r.cfg, r.c, r.scores); err != nil {
			return err
		}
	}
	var beforeSIDs []int32
	if !r.c.PreserveIdealWeights && r.cfg.Allocation.Method != "equal" && (r.cfg.Selection.RetainRank > 0 || r.cfg.Selection.Dropout > 0) {
		beforeSIDs = mapSIDs(r.desired)
	}
	r.p.applyRetention(r.c, r.s, r.desired, r.cfg)
	if beforeSIDs != nil && !slices.Equal(beforeSIDs, mapSIDs(r.desired)) {
		r.desired, err = AllocateSelectedContext(r.desired, r.cfg, r.c, r.scores)
	}
	return err
}

func (p *LifecyclePolicy) applyRetention(c PortfolioContext, s LifecycleState, desired map[int32]float64, cfg PortfolioPolicyConfig) {
	points := policyScores(c.Frame, c.Universe, c.ScoreName)
	rk := retentionRanks{rankLong: map[int32]int{}, rankShort: map[int32]int{}, scoreBySID: map[int32]float64{}, cfg: &cfg}
	for i, v := range points {
		rk.rankLong[v.sid] = i + 1
		rk.scoreBySID[v.sid] = v.score
	}
	shortPoints := slices.Clone(points)
	sort.Slice(shortPoints, func(i, j int) bool {
		if shortPoints[i].score != shortPoints[j].score {
			return shortPoints[i].score < shortPoints[j].score
		}
		return shortPoints[i].sid < shortPoints[j].sid
	})
	for i, v := range shortPoints {
		rk.rankShort[v.sid] = i + 1
	}
	retained := map[int32]bool{}
	rk.retainRanked(c, s, desired, retained)
	if cfg.Selection.Dropout > 0 {
		rk.retainDropout(c, s, desired, retained)
	}
	rk.trimToSlots(s, desired, retained)
}

// retentionRanks holds the long/short ranks and scores of the current frame for the retention rules.
type retentionRanks struct {
	rankLong, rankShort map[int32]int
	scoreBySID          map[int32]float64
	cfg                 *PortfolioPolicyConfig
}

func (rk *retentionRanks) passesGate(sid int32, direction int) bool {
	if direction > 0 && rk.cfg.Selection.LongMinScore != nil {
		return rk.scoreBySID[sid] >= *rk.cfg.Selection.LongMinScore
	}
	if direction < 0 && rk.cfg.Selection.ShortMaxScore != nil {
		return rk.scoreBySID[sid] <= *rk.cfg.Selection.ShortMaxScore
	}
	return true
}

// retainRanked keeps incumbents still within RetainRank on their side.
func (rk *retentionRanks) retainRanked(c PortfolioContext, s LifecycleState, desired map[int32]float64, retained map[int32]bool) {
	cfg := rk.cfg
	for _, sid := range mapSIDs(s.Assets) {
		a := s.Assets[sid]
		if a == nil || c.GridTime < a.CooldownUntil || a.Forced {
			continue
		}
		rank := rk.rankLong[sid]
		budget := cfg.LongNotional
		k := cfg.Selection.LongK
		if a.Direction < 0 {
			rank = rk.rankShort[sid]
			budget = cfg.ShortNotional
			k = cfg.Selection.ShortK
		}
		if rank > 0 && budget > 0 && rk.passesGate(sid, a.Direction) && cfg.Selection.RetainRank > 0 && rank <= cfg.Selection.RetainRank && !a.Exiting && a.Last.Value != "0" {
			if _, ok := desired[sid]; !ok && k > 0 {
				desired[sid] = float64(a.Direction) * budget / float64(k)
				retained[sid] = true
			}
		}
	}
}

// retainDropout keeps all but the Dropout weakest excluded incumbents of each side at their last weight.
func (rk *retentionRanks) retainDropout(c PortfolioContext, s LifecycleState, desired map[int32]float64, retained map[int32]bool) {
	cfg := rk.cfg
	for _, side := range []int{1, -1} {
		var excluded []int32
		rank := rk.rankLong
		sideBudget := cfg.LongNotional
		if side < 0 {
			rank = rk.rankShort
			sideBudget = cfg.ShortNotional
		}
		if sideBudget <= 0 {
			continue
		}
		for _, sid := range mapSIDs(s.Assets) {
			a := s.Assets[sid]
			if a == nil || c.GridTime < a.CooldownUntil || a.Forced {
				continue
			}
			if _, ok := desired[sid]; ok || a.Direction != side || a.Last.Value == "0" || a.Exiting || rank[sid] == 0 || !rk.passesGate(sid, side) {
				continue
			}
			excluded = append(excluded, sid)
		}
		sort.Slice(excluded, func(i, j int) bool {
			if rank[excluded[i]] != rank[excluded[j]] {
				return rank[excluded[i]] > rank[excluded[j]]
			}
			return excluded[i] < excluded[j]
		})
		for index, sid := range excluded {
			a := s.Assets[sid]
			if index < cfg.Selection.Dropout {
				continue
			}
			w, e := allocationWeight(a.Last, c, sid)
			if e == nil {
				desired[sid] = w
				retained[sid] = true
			}
		}
	}
}

// trimToSlots lets retained incumbents consume selector slots, replacing the weakest new SID.
func (rk *retentionRanks) trimToSlots(s LifecycleState, desired map[int32]float64, retained map[int32]bool) {
	cfg := rk.cfg
	for _, side := range []int{1, -1} {
		limit := cfg.Selection.LongK
		if side < 0 {
			limit = cfg.Selection.ShortK
		}
		if limit <= 0 {
			continue
		}
		var candidates []int32
		count := 0
		for sid, w := range desired {
			if signed(w) == side {
				count++
				if !retained[sid] && s.Assets[sid] == nil {
					candidates = append(candidates, sid)
				}
			}
		}
		sortByRank := func(i, j int) bool {
			r1, r2 := rk.rankLong[candidates[i]], rk.rankLong[candidates[j]]
			if side < 0 {
				r1, r2 = rk.rankShort[candidates[i]], rk.rankShort[candidates[j]]
			}
			if r1 != r2 {
				return r1 > r2
			}
			return candidates[i] > candidates[j]
		}
		sort.Slice(candidates, sortByRank)
		for _, sid := range candidates {
			if count <= limit {
				break
			}
			delete(desired, sid)
			count--
		}
	}
}
