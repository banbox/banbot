package research

import (
	"math"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
)

func numMap(sids []int32, vs ...float64) map[int32]fcore.Numeric {
	m := map[int32]fcore.Numeric{}
	for i, sid := range sids {
		m[sid] = number(vs[i])
	}
	return m
}

func wantNear(t *testing.T, name string, got fcore.Numeric, want float64) {
	t.Helper()
	if !valid(got) || math.Abs(got.Value-want) > 1e-12 {
		t.Fatalf("%s = %+v, want %v", name, got, want)
	}
}

func findGroup(t *testing.T, gs []GroupMetrics, name string, unlabeled bool) GroupMetrics {
	t.Helper()
	for _, g := range gs {
		if g.Group == name && g.Unlabeled == unlabeled {
			return g
		}
	}
	t.Fatalf("group %q/%v missing in %+v", name, unlabeled, gs)
	return GroupMetrics{}
}

// x=1..4, y=(1,3,2,4): means 2.5; dx=(-1.5,-.5,.5,1.5), dy=(-1.5,.5,-.5,1.5); Sxy=2.25-.25-.25+2.25=4, Sxx=Syy=5, IC=.8.
// A={1,2}: cross 2.25-.25=2 -> .4; B={3}: -.25 -> -.05; sid 4 is unlabeled: 2.25 -> .45; sum .8.
func TestGroupContributionsAreAdditive(t *testing.T) {
	sids := []int32{1, 2, 3, 4}
	x, y := numMap(sids, 1, 2, 3, 4), numMap(sids, 1, 3, 2, 4)
	gs := groupMetrics(sids, x, y, map[int32]string{1: "A", 2: "A", 3: "B"})
	if len(gs) != 3 || gs[0].Group != "A" || gs[1].Group != "B" || !gs[2].Unlabeled || gs[2].Group != "" {
		t.Fatalf("order/labels: %+v", gs)
	}
	wantNear(t, "A", findGroup(t, gs, "A", false).Contribution, .4)
	wantNear(t, "B", findGroup(t, gs, "B", false).Contribution, -.05)
	wantNear(t, "unlabeled", findGroup(t, gs, "", true).Contribution, .45)
	sum := 0.0
	for _, g := range gs {
		sum += g.Contribution.Value
	}
	wantNear(t, "sum", number(sum), correlation(paired(sids, x, y), false).Value)
	a := findGroup(t, gs, "A", false)
	// inside A the two points (1,1),(2,3) are perfectly correlated; ranks 0..3 give positions (0+1/3)/2
	wantNear(t, "A ic", a.IC, 1)
	wantNear(t, "A mean return", a.MeanReturn, 2)
	wantNear(t, "A factor rank", a.FactorRank, 1.0/6)
	if valid(a.LongShort) {
		t.Fatal("two members must have no long-short")
	}
}

func TestGroupNameCannotCollideWithUnlabeled(t *testing.T) {
	sids := []int32{1, 2, 3}
	gs := groupMetrics(sids, numMap(sids, 1, 2, 3), numMap(sids, 1, 2, 4), map[int32]string{1: "(unlabeled)", 2: "unlabeled", 3: ""})
	if len(gs) != 3 || gs[2].Group != "" || !gs[2].Unlabeled || gs[0].Unlabeled || gs[1].Unlabeled {
		t.Fatalf("%+v", gs)
	}
}

// Six members, x=1..6, y=(0,1,3,2,6,5): terciles of k=2: bottom (0+1)/2=.5, top (6+5)/2=5.5, spread 5.
func TestGroupLongShortTercile(t *testing.T) {
	sids := []int32{1, 2, 3, 4, 5, 6}
	grp := map[int32]string{}
	for _, s := range sids {
		grp[s] = "G"
	}
	x, y := numMap(sids, 1, 2, 3, 4, 5, 6), numMap(sids, 0, 1, 3, 2, 6, 5)
	gs := groupMetrics(sids, x, y, grp)
	wantNear(t, "long-short", gs[0].LongShort, 5)
	neg := numMap(sids, -1, -2, -3, -4, -5, -6)
	gn := groupMetrics(sids, neg, y, grp)
	wantNear(t, "negated long-short", gn[0].LongShort, -5)
	wantNear(t, "negated ic", gn[0].IC, -gs[0].IC.Value)
	wantNear(t, "negated contribution", gn[0].Contribution, -gs[0].Contribution.Value)
	// one pair short of the minimum
	gs = groupMetrics(sids[:5], x, y, grp)
	if valid(gs[0].LongShort) {
		t.Fatal("five members must have no long-short")
	}
}

func TestGroupEdgeCases(t *testing.T) {
	sids := []int32{1, 2, 3}
	x, y := numMap(sids, 1, 2, 3), numMap(sids, 1, 2, 3)
	if groupMetrics(sids, x, y, nil) != nil {
		t.Fatal("nil groups must disable the split")
	}
	// constant return: IC and contributions are null, the group still reports its pairs and mean return
	gs := groupMetrics(sids, x, numMap(sids, 5, 5, 5), map[int32]string{1: "A", 2: "A", 3: "A"})
	if valid(gs[0].IC) || valid(gs[0].Contribution) || gs[0].Pairs != 3 {
		t.Fatalf("%+v", gs[0])
	}
	wantNear(t, "mean return", gs[0].MeanReturn, 5)
	// missing values drop out of the pairs
	x[2] = fcore.Numeric{Validity: fcore.Missing}
	gs = groupMetrics(sids, x, y, map[int32]string{1: "A", 2: "A", 3: "A"})
	if gs[0].Pairs != 2 {
		t.Fatalf("%+v", gs[0])
	}
	if groupMetrics(nil, x, y, map[int32]string{}) != nil {
		t.Fatal("no pairs must yield no groups")
	}
}

func groupReport(dt int64, gs []GroupMetrics, ic fcore.Numeric) Report {
	return Report{DecisionTime: dt, Columns: map[string]ColumnMetrics{"f": {Labels: map[string]LabelMetrics{"h": {IC: ic, Groups: gs}}}}}
}

// Decision 1 is the case of TestGroupContributionsAreAdditive (IC .8). Decision 2 keeps only sids 1,2 (x=1,2; y=1,3,
// IC 1), so B and unlabeled are absent there. Mean contributions: A (.4+1)/2=.7, B -.05/2, unlabeled .45/2; sum .9
// equals the mean IC (.8+1)/2. Pairs: 4+2=6 in total; A 4, B 1, unlabeled 1.
func TestBuildGroupsMeanContributionSumsToMeanIC(t *testing.T) {
	grp := map[int32]string{1: "A", 2: "A", 3: "B"}
	all := []int32{1, 2, 3, 4}
	x1, y1 := numMap(all, 1, 2, 3, 4), numMap(all, 1, 3, 2, 4)
	x2, y2 := numMap(all[:2], 1, 2), numMap(all[:2], 1, 3)
	ic1, ic2 := correlation(paired(all, x1, y1), false), correlation(paired(all, x2, y2), false)
	reports := []Report{
		groupReport(1, groupMetrics(all, x1, y1, grp), ic1),
		groupReport(2, groupMetrics(all, x2, y2, grp), ic2),
	}
	got := buildGroups(reports, "f", "h")
	if len(got) != 3 || got[0].Group != "A" || got[1].Group != "B" || !got[2].Unlabeled {
		t.Fatalf("%+v", got)
	}
	want := map[string]float64{"A": .7, "B": -.025, "": .225}
	sum := 0.0
	for _, g := range got {
		if g.MeanContribution == nil || math.Abs(*g.MeanContribution-want[g.Group]) > 1e-12 {
			t.Fatalf("%q contribution %v, want %v", g.Group, g.MeanContribution, want[g.Group])
		}
		sum += *g.MeanContribution
	}
	if math.Abs(sum-(.8+1)/2) > 1e-12 {
		t.Fatalf("sum %v", sum)
	}
	a, b := got[0], got[1]
	if a.Decisions != 2 || b.Decisions != 1 || a.MeanPairs != 2 || b.MeanPairs != 1 {
		t.Fatalf("%+v %+v", a, b)
	}
	if math.Abs(a.ShareOfPairs-4.0/6) > 1e-12 || math.Abs(b.ShareOfPairs-1.0/6) > 1e-12 {
		t.Fatalf("shares %v %v", a.ShareOfPairs, b.ShareOfPairs)
	}
	if a.Sections != 2 || a.MeanIC == nil || math.Abs(*a.MeanIC-1) > 1e-12 || a.MeanLongShort != nil {
		t.Fatalf("%+v", a)
	}
}

func TestBuildGroupsWithoutGroupData(t *testing.T) {
	for _, reports := range [][]Report{nil, {groupReport(1, nil, number(.1))}, {{DecisionTime: 1}}} {
		got := buildGroups(reports, "f", "h")
		if got == nil || len(got) != 0 {
			t.Fatalf("want empty non-nil, got %#v", got)
		}
	}
}
