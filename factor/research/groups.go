package research

import (
	"math"
	"sort"

	fcore "github.com/banbox/banbot/factor/core"
)

// MinGroupLongShort is the smallest number of pairs of a group at one decision for its long-short return: the
// group is cut into terciles by factor value and the top third's mean return minus the bottom third's is taken
// (k = pairs/3 instruments each, ties by SID). Smaller groups have no long-short return (null), never a crude one.
const MinGroupLongShort = 6

// GroupMetrics is the cross-sectional result inside one instrument group at one decision and label horizon.
// Instruments missing from EvaluationSpec.Groups (or mapped to "") form one group with Unlabeled set; its Group
// is empty, so it can never be confused with a configured group of any name.
type GroupMetrics struct {
	Group     string
	Unlabeled bool `json:",omitempty"`
	// Pairs is the number of group members with both a valid factor value and a matured label.
	Pairs        int
	IC, RankIC   fcore.Numeric // inside the group
	MeanReturn   fcore.Numeric // mean label return of the pairs
	FactorRank   fcore.Numeric // mean position of the members in the whole cross-section's factor ranking, 0 = lowest, 1 = highest
	LongShort    fcore.Numeric // tercile long-short return inside the group, see MinGroupLongShort
	Contribution fcore.Numeric // exact additive share of the cross-sectional Pearson IC, see groupMetrics
}

// GroupAnalysis aggregates GroupMetrics of one group over the decisions.
type GroupAnalysis struct {
	Group     string `json:"group"`
	Unlabeled bool   `json:"unlabeled"`
	// Decisions counts the decisions where the group had at least one pair; Sections those with a valid IC.
	Decisions int `json:"decisions"`
	Sections  int `json:"sections"`
	// MeanPairs is the mean pair count over the decisions the group is present in; ShareOfPairs the group's pairs
	// over all groups' pairs of all decisions (absent decisions count as zero pairs).
	MeanPairs    float64  `json:"mean_pairs"`
	ShareOfPairs float64  `json:"share_of_pairs"`
	MeanIC       *float64 `json:"mean_ic"`
	MeanRankIC   *float64 `json:"mean_rank_ic"`
	RankICIR     *float64 `json:"rank_ic_ir"`
	MeanReturn   *float64 `json:"mean_return"`
	// MeanFactorRank is the mean position of the group in the factor ranking of the whole cross-section (0.5 =
	// neutral): it shows a group the factor systematically favors or avoids.
	MeanFactorRank *float64 `json:"mean_factor_rank"`
	// MeanContribution is the group's part of the mean cross-sectional IC: the sum of its per-decision
	// contributions over the decisions with a valid cross-sectional IC, divided by the number of those decisions
	// (a decision where the group is absent contributes 0), so the contributions of all groups sum to the mean IC.
	MeanContribution *float64 `json:"mean_contribution"`
	MeanLongShort    *float64 `json:"mean_long_short"`
}

type groupKey struct {
	name      string
	unlabeled bool
}

func sortedGroupLess(a, b groupKey) bool {
	if a.unlabeled != b.unlabeled {
		return b.unlabeled
	}
	return a.name < b.name
}

// groupMetrics splits the valid (factor, label) pairs by group. Contribution is the exact decomposition of the
// cross-sectional Pearson IC over all pairs: sum over the members of (x-meanX)(y-meanY) / (sqrt(Sxx)*sqrt(Syy)) with
// the full cross-section means, so the contributions of all groups add up to the IC. Null when the IC is null.
func groupMetrics(sids []int32, values, returns map[int32]fcore.Numeric, groups map[int32]string) []GroupMetrics {
	if groups == nil {
		return nil
	}
	p := paired(sids, values, returns)
	n := len(p)
	if n == 0 {
		return nil
	}
	xs := make([]float64, n)
	var mx, my float64
	for i, row := range p {
		xs[i] = row.x
		mx += row.x
		my += row.y
	}
	mx, my = mx/float64(n), my/float64(n)
	var sxx, syy float64
	for _, row := range p {
		sxx += (row.x - mx) * (row.x - mx)
		syy += (row.y - my) * (row.y - my)
	}
	denom := math.Sqrt(sxx) * math.Sqrt(syy)
	contribOK := n >= 2 && sxx > 0 && syy > 0 && finiteValues(denom) && denom > 0
	rank := ranks(xs)

	type bucket struct {
		key              groupKey
		pts              []pair
		cross, ret, rpos float64
	}
	index := map[groupKey]*bucket{}
	for i, row := range p {
		name, ok := groups[row.sid]
		k := groupKey{name, false}
		if !ok || name == "" {
			k = groupKey{"", true}
		}
		b := index[k]
		if b == nil {
			b = &bucket{key: k}
			index[k] = b
		}
		b.pts = append(b.pts, row)
		b.cross += (row.x - mx) * (row.y - my)
		b.ret += row.y
		if n > 1 {
			b.rpos += rank[i] / float64(n-1)
		}
	}
	buckets := make([]*bucket, 0, len(index))
	for _, b := range index {
		buckets = append(buckets, b)
	}
	sort.Slice(buckets, func(i, j int) bool { return sortedGroupLess(buckets[i].key, buckets[j].key) })
	out := make([]GroupMetrics, 0, len(buckets))
	for _, b := range buckets {
		m := b.pts
		g := GroupMetrics{Group: b.key.name, Unlabeled: b.key.unlabeled, Pairs: len(m), IC: correlation(m, false), RankIC: correlation(m, true),
			MeanReturn: validNum(b.ret / float64(len(m))), FactorRank: invalid(), LongShort: invalid(), Contribution: invalid()}
		if n > 1 {
			g.FactorRank = validNum(b.rpos / float64(len(m)))
		}
		if contribOK {
			g.Contribution = validNum(b.cross / denom)
		}
		if len(m) >= MinGroupLongShort {
			sort.Slice(m, func(i, j int) bool {
				if m[i].x != m[j].x {
					return m[i].x < m[j].x
				}
				return m[i].sid < m[j].sid
			})
			k := len(m) / 3
			var lo, hi float64
			for i := 0; i < k; i++ {
				lo += m[i].y
				hi += m[len(m)-1-i].y
			}
			g.LongShort = validNum((hi - lo) / float64(k))
		}
		out = append(out, g)
	}
	return out
}

func validNum(v float64) fcore.Numeric { return fcore.Numeric{Value: v, Validity: fcore.Valid} }

// buildGroups aggregates the per-decision group metrics of one column and label. It returns an empty slice when no
// report carries group data (old events, no group configured).
func buildGroups(reports []Report, column, label string) []GroupAnalysis {
	type acc struct {
		decisions, pairs               int
		ic, rank, ret, fr, contrib, ls running
	}
	accs := map[groupKey]*acc{}
	totalPairs, contribDecisions := 0, 0
	for _, r := range reports {
		lm, ok := r.Columns[column].Labels[label]
		if !ok || len(lm.Groups) == 0 {
			continue
		}
		hasContrib := false
		for _, g := range lm.Groups {
			k := groupKey{g.Group, g.Unlabeled}
			a := accs[k]
			if a == nil {
				a = &acc{}
				accs[k] = a
			}
			a.decisions++
			a.pairs += g.Pairs
			totalPairs += g.Pairs
			for _, f := range []struct {
				s *running
				n fcore.Numeric
			}{{&a.ic, g.IC}, {&a.rank, g.RankIC}, {&a.ret, g.MeanReturn}, {&a.fr, g.FactorRank}, {&a.contrib, g.Contribution}, {&a.ls, g.LongShort}} {
				if valid(f.n) {
					f.s.add(f.n.Value)
				}
			}
			hasContrib = hasContrib || valid(g.Contribution)
		}
		if hasContrib {
			contribDecisions++
		}
	}
	keys := make([]groupKey, 0, len(accs))
	for k := range accs {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return sortedGroupLess(keys[i], keys[j]) })
	out := make([]GroupAnalysis, 0, len(keys))
	for _, k := range keys {
		a := accs[k]
		ga := GroupAnalysis{Group: k.name, Unlabeled: k.unlabeled, Decisions: a.decisions, Sections: a.ic.Count,
			MeanPairs: float64(a.pairs) / float64(a.decisions), RankICIR: numPtr(a.rank.ir())}
		if totalPairs > 0 {
			ga.ShareOfPairs = float64(a.pairs) / float64(totalPairs)
		}
		ga.MeanIC, ga.MeanRankIC = runningMean(a.ic), runningMean(a.rank)
		ga.MeanReturn, ga.MeanFactorRank, ga.MeanLongShort = runningMean(a.ret), runningMean(a.fr), runningMean(a.ls)
		if contribDecisions > 0 {
			v := a.contrib.Mean * float64(a.contrib.Count) / float64(contribDecisions)
			ga.MeanContribution = &v
		}
		out = append(out, ga)
	}
	return out
}

func runningMean(s running) *float64 {
	if s.Count == 0 {
		return nil
	}
	v := s.Mean
	return &v
}
