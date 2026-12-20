package research

import (
	"math"
	"testing"
)

func fp(v float64) *float64 { return &v }

// redundancyInput builds an analysis whose columns are cols with the symmetric mean correlations in pairs.
func redundancyInput(cols []string, pairs map[[2]string]float64, rankIR map[string]map[string]float64) StrategyAnalysis {
	n := len(cols)
	cm := CorrelationMatrix{Columns: cols, Matrix: make([][]*float64, n), Sections: make([][]int, n)}
	for i, a := range cols {
		cm.Matrix[i], cm.Sections[i] = make([]*float64, n), make([]int, n)
		for j, b := range cols {
			if i == j {
				cm.Matrix[i][j] = fp(1)
			} else if v, ok := pairs[[2]string{a, b}]; ok {
				cm.Matrix[i][j] = fp(v)
			} else if v, ok := pairs[[2]string{b, a}]; ok {
				cm.Matrix[i][j] = fp(v)
			}
		}
	}
	out := StrategyAnalysis{Correlations: cm}
	for _, c := range cols {
		col := ColumnAnalysis{Column: c}
		// horizons: h1 < h5
		for _, l := range []struct {
			name string
			ms   int64
		}{{"h1", 1}, {"h5", 5}} {
			la := LabelAnalysis{Label: l.name, HorizonMS: l.ms}
			if v, ok := rankIR[c][l.name]; ok {
				la.RankICIR = fp(v)
			}
			col.Labels = append(col.Labels, la)
		}
		out.Columns = append(out.Columns, col)
	}
	return out
}

func TestRedundancyClusterRepresentativeAndSign(t *testing.T) {
	cols := []string{"a", "b", "c", "d", "score"}
	pairs := map[[2]string]float64{
		{"a", "b"}: .9, {"a", "c"}: -.8, {"b", "c"}: .75, {"a", "d"}: .1, {"a", "score"}: .99, {"b", "score"}: .99,
	}
	ir := map[string]map[string]float64{
		"a": {"h1": .5, "h5": .1}, "b": {"h1": -.4, "h5": 9}, "c": {"h1": .3}, "d": {"h1": 1},
	}
	ra := buildRedundancy(redundancyInput(cols, pairs, ir))
	if ra == nil || ra.Threshold != .7 || len(ra.Clusters) != 1 || len(ra.Independent) != 1 || ra.Independent[0] != "d" {
		t.Fatalf("%+v", ra)
	}
	cl := ra.Clusters[0]
	if len(cl.Columns) != 3 || cl.Representative != "a" || cl.RepresentativeLabel != "h1" {
		t.Fatalf("%+v", cl) // score excluded; h1 is shorter than h5 so b's huge h5 IR is ignored
	}
	if cl.MaxAbsCorr != .9 || math.Abs(cl.MeanAbsCorr-(.9+.8+.75)/3) > 1e-12 {
		t.Fatalf("max/mean %v %v", cl.MaxAbsCorr, cl.MeanAbsCorr)
	}
	if len(cl.Dropped) != 2 || cl.Dropped[0].Column != "b" || *cl.Dropped[0].Correlation != .9 || cl.Dropped[0].Inverted ||
		cl.Dropped[1].Column != "c" || *cl.Dropped[1].Correlation != -.8 || !cl.Dropped[1].Inverted {
		t.Fatalf("%+v", cl.Dropped)
	}
	// the representative follows |IR|: with b stronger (negative IR counts by magnitude) b wins
	ir["b"]["h1"] = -.7
	if rep := buildRedundancy(redundancyInput(cols, pairs, ir)).Clusters[0].Representative; rep != "b" {
		t.Fatalf("rep %s", rep)
	}
}

// a-b .9 merges first; c is .75 to b but only .5 to a, so complete linkage keeps it out.
func TestRedundancyCompleteLinkageAndNull(t *testing.T) {
	cols := []string{"a", "b", "c", "d"}
	pairs := map[[2]string]float64{{"a", "b"}: .9, {"b", "c"}: .75, {"a", "c"}: .5, {"c", "d"}: .95}
	delete(pairs, [2]string{"c", "d"}) // d has only null correlations
	ra := buildRedundancy(redundancyInput(cols, pairs, nil))
	if len(ra.Clusters) != 1 || len(ra.Clusters[0].Columns) != 2 || len(ra.Independent) != 2 || ra.Independent[0] != "c" || ra.Independent[1] != "d" {
		t.Fatalf("%+v", ra)
	}
	// no rank IC IR anywhere: first column by name, no label
	if cl := ra.Clusters[0]; cl.Representative != "a" || cl.RepresentativeLabel != "" {
		t.Fatalf("%+v", cl)
	}
}

func TestRedundancyTieByNameAndThresholdBoundary(t *testing.T) {
	cols := []string{"a", "b"}
	ir := map[string]map[string]float64{"a": {"h1": .5}, "b": {"h1": -.5}}
	ra := buildRedundancy(redundancyInput(cols, map[[2]string]float64{{"a", "b"}: -.7}, ir))
	if len(ra.Clusters) != 1 || ra.Clusters[0].Representative != "a" || !ra.Clusters[0].Dropped[0].Inverted {
		t.Fatalf("%+v", ra) // |-.7| meets the >= threshold; equal |IR| goes to the smaller name
	}
	ra = buildRedundancy(redundancyInput(cols, map[[2]string]float64{{"a", "b"}: .69}, ir))
	if len(ra.Clusters) != 0 || len(ra.Independent) != 2 {
		t.Fatalf("%+v", ra)
	}
}

func TestRedundancyTooFewColumns(t *testing.T) {
	if buildRedundancy(StrategyAnalysis{}) != nil {
		t.Fatal("empty")
	}
	in := redundancyInput([]string{"a", "score"}, map[[2]string]float64{{"a", "score"}: .99}, nil)
	if buildRedundancy(in) != nil {
		t.Fatal("score only counts as no second column")
	}
}
