package research

import (
	"math"
	"sort"
)

// RedundancyThreshold is the |mean cross-sectional correlation| from which two factor columns count as the same
// information.
const RedundancyThreshold = 0.7

// RedundancyAnalysis groups factor columns that carry the same information. It is a report only: nothing is removed
// from the run. The representative is chosen on the same sample the factors were evaluated on, so it is a
// suggestion that needs out-of-sample confirmation, not a selection result.
//
// Columns are clustered hierarchically with complete linkage on the similarity |mean correlation|
// (CorrelationMatrix): two clusters merge, most similar first, only while every cross pair has similarity >=
// Threshold, so every pair inside a cluster meets it. A null correlation is not similar. The composite "score"
// column is a combination of the others and is excluded.
type RedundancyAnalysis struct {
	Threshold float64 `json:"threshold"`
	// Clusters holds the groups of two or more columns; Independent the columns that joined no cluster.
	Clusters    []RedundancyCluster `json:"clusters"`
	Independent []string            `json:"independent"`
}

// RedundancyCluster is a set of mutually correlated columns, sorted by name.
type RedundancyCluster struct {
	Columns []string `json:"columns"`
	// Representative is the column with the highest |rank IC IR| on RepresentativeLabel (ties by name). The label is
	// the shortest-horizon one on which at least one member has a rank IC IR; members without it rank last. Empty
	// when no member has any.
	Representative      string `json:"representative"`
	RepresentativeLabel string `json:"representative_label"`
	// MaxAbsCorr and MeanAbsCorr are over the column pairs of the cluster.
	MaxAbsCorr  float64 `json:"max_abs_corr"`
	MeanAbsCorr float64 `json:"mean_abs_corr"`
	// Dropped are the other columns with their correlation to the representative.
	Dropped []RedundantColumn `json:"dropped"`
}

// RedundantColumn is a cluster member other than the representative. Correlation keeps its sign: a strongly
// negative value is the same information with inverted direction (Inverted).
type RedundantColumn struct {
	Column      string   `json:"column"`
	Correlation *float64 `json:"correlation"`
	Inverted    bool     `json:"inverted"`
}

// scoreColumn is the composite of the other columns.
const scoreColumn = "score"

func buildRedundancy(out StrategyAnalysis) *RedundancyAnalysis {
	cm := out.Correlations
	var idx []int
	for i, name := range cm.Columns {
		if name != scoreColumn {
			idx = append(idx, i)
		}
	}
	if len(idx) < 2 {
		return nil
	}
	names := make([]string, len(idx))
	for i, c := range idx {
		names[i] = cm.Columns[c]
	}
	corr := func(a, b int) *float64 { return cm.Matrix[idx[a]][idx[b]] }
	sim := func(a, b int) float64 {
		if v := corr(a, b); v != nil {
			return math.Abs(*v)
		}
		return 0
	}
	clusters := make([][]int, len(idx))
	for i := range clusters {
		clusters[i] = []int{i}
	}
	for {
		bi, bj, best := -1, -1, RedundancyThreshold
		for i := range clusters {
			for j := i + 1; j < len(clusters); j++ {
				// complete linkage: the weakest cross pair
				link := math.Inf(1)
				for _, a := range clusters[i] {
					for _, b := range clusters[j] {
						link = math.Min(link, sim(a, b))
					}
				}
				if link >= best && (bi < 0 || link > best) {
					bi, bj, best = i, j, link
				}
			}
		}
		if bi < 0 {
			break
		}
		clusters[bi] = append(clusters[bi], clusters[bj]...)
		clusters = append(clusters[:bj], clusters[bj+1:]...)
	}
	ra := &RedundancyAnalysis{Threshold: RedundancyThreshold, Clusters: []RedundancyCluster{}, Independent: []string{}}
	colByName := map[string]ColumnAnalysis{}
	for _, c := range out.Columns {
		colByName[c.Column] = c
	}
	for _, members := range clusters {
		sort.Ints(members) // idx follows the sorted column names
		if len(members) == 1 {
			ra.Independent = append(ra.Independent, names[members[0]])
			continue
		}
		cl := RedundancyCluster{Columns: make([]string, len(members)), Dropped: []RedundantColumn{}}
		var sum float64
		pairs := 0
		for i, a := range members {
			cl.Columns[i] = names[a]
			for _, b := range members[i+1:] {
				s := sim(a, b)
				cl.MaxAbsCorr = math.Max(cl.MaxAbsCorr, s)
				sum += s
				pairs++
			}
		}
		cl.MeanAbsCorr = sum / float64(pairs)
		rep, label := pickRepresentative(cl.Columns, colByName)
		cl.Representative, cl.RepresentativeLabel = names[members[rep]], label
		for i, a := range members {
			if i == rep {
				continue
			}
			d := RedundantColumn{Column: names[a], Correlation: corr(a, members[rep])}
			d.Inverted = d.Correlation != nil && *d.Correlation < 0
			cl.Dropped = append(cl.Dropped, d)
		}
		ra.Clusters = append(ra.Clusters, cl)
	}
	sort.Slice(ra.Clusters, func(i, j int) bool { return ra.Clusters[i].Columns[0] < ra.Clusters[j].Columns[0] })
	sort.Strings(ra.Independent)
	return ra
}

// pickRepresentative returns the position (columns are sorted by name) of the member with the highest |rank IC IR| on
// the shortest-horizon label any member has one for, and that label.
func pickRepresentative(columns []string, byName map[string]ColumnAnalysis) (int, string) {
	type cand struct {
		horizon int64
		name    string
	}
	var order []cand
	seen := map[string]bool{}
	for _, c := range columns {
		for _, l := range byName[c].Labels {
			if l.RankICIR != nil && !seen[l.Label] {
				seen[l.Label] = true
				order = append(order, cand{l.HorizonMS, l.Label})
			}
		}
	}
	if len(order) == 0 {
		return 0, ""
	}
	sort.Slice(order, func(i, j int) bool {
		if order[i].horizon != order[j].horizon {
			return order[i].horizon < order[j].horizon
		}
		return order[i].name < order[j].name
	})
	label := order[0].name
	best, bestAbs := 0, -1.0
	for i, c := range columns {
		for _, l := range byName[c].Labels {
			if l.Label == label && l.RankICIR != nil && math.Abs(*l.RankICIR) > bestAbs {
				best, bestAbs = i, math.Abs(*l.RankICIR)
			}
		}
	}
	return best, label
}
