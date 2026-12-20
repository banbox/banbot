package research

import (
	"math"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
)

func near(p *float64, want float64) bool { return p != nil && math.Abs(*p-want) < 1e-9 }

func column(vals ...float64) map[int32]fcore.Numeric {
	m := map[int32]fcore.Numeric{}
	for i, v := range vals {
		m[int32(i+1)] = number(v)
	}
	return m
}

func TestLagICsAndAutocorrelations(t *testing.T) {
	sids := []int32{1, 2, 3, 4}
	returns := column(1, 2, 3, 4)
	lagged := []LaggedColumns{
		{Lag: 1, Columns: map[string]map[int32]fcore.Numeric{"f": column(1, 2, 3, 4)}},
		{Lag: 2, Columns: map[string]map[int32]fcore.Numeric{"f": column(4, 3, 2, 1)}},
		{Lag: 3, Columns: map[string]map[int32]fcore.Numeric{"other": column(1, 2, 3, 4)}},
	}
	got := lagICs("f", sids, returns, lagged)
	if len(got) != 2 || got[0].Lag != 1 || got[0].Pairs != 4 || got[0].IC.Value != 1 || got[0].RankIC.Value != 1 || got[1].IC.Value != -1 || got[1].RankIC.Value != -1 {
		t.Fatalf("lag ICs: %+v", got)
	}
	// spearman of [1,2,3,4] vs [2,1,4,3]: sum d^2 = 4, rho = 1-6*4/(4*15) = 0.6
	l := []LaggedColumns{{Lag: 1, Columns: map[string]map[int32]fcore.Numeric{"f": column(2, 1, 4, 3)}}}
	ac := lagAutocorrelations("f", sids, column(1, 2, 3, 4), l)
	if len(ac) != 1 || math.Abs(ac[0].Value.Value-.6) > 1e-12 {
		t.Fatalf("autocorrelation: %+v", ac)
	}
	if len(lagAutocorrelations("f", sids, column(1, 2, 3, 4), lagged[2:])) != 0 {
		t.Fatal("missing column produced an entry")
	}
	// constant lagged column: entry with invalid value
	c := lagICs("f", sids, returns, []LaggedColumns{{Lag: 1, Columns: map[string]map[int32]fcore.Numeric{"f": column(1, 1, 1, 1)}}})
	if len(c) != 1 || c[0].IC.Validity == fcore.Valid {
		t.Fatalf("constant column: %+v", c)
	}
}

func decayReport(at int64, rank0 float64, lags map[int]float64, ac map[int]float64) Report {
	lm := LabelMetrics{HorizonMS: 10, IC: number(rank0), RankIC: number(rank0)}
	for lag := 1; lag <= 5; lag++ {
		if v, ok := lags[lag]; ok {
			lm.LagIC = append(lm.LagIC, LagIC{Lag: lag, Pairs: 10, IC: number(v), RankIC: number(v)})
		}
	}
	cm := ColumnMetrics{Labels: map[string]LabelMetrics{"r": lm}}
	for lag := 1; lag <= 5; lag++ {
		if v, ok := ac[lag]; ok {
			cm.LagAutocorrelation = append(cm.LagAutocorrelation, LagValue{Lag: lag, Value: number(v)})
		}
	}
	return Report{DecisionTime: at, Columns: map[string]ColumnMetrics{"f": cm}}
}

func TestBuildDecayExponential(t *testing.T) {
	var groups [][]Report
	for i := int64(0); i < 4; i++ {
		// a second report of the same decision (another label) must not double count autocorrelation, and its label is not in the column
		r := decayReport(i*1000, .2, map[int]float64{1: .1, 2: .05, 3: .025}, map[int]float64{1: .5, 2: .25, 3: .125})
		other := decayReport(i*1000, .9, map[int]float64{1: .9}, map[int]float64{1: .5, 2: .25, 3: .125})
		other.Columns["f"].Labels["s"] = other.Columns["f"].Labels["r"]
		delete(other.Columns["f"].Labels, "r")
		groups = append(groups, []Report{r, other})
	}
	col := ColumnAnalysis{Column: "f", Labels: []LabelAnalysis{{Label: "r", HorizonMS: 10}}}
	d := buildDecay(col, groups)
	if d == nil || len(d.LagCurves) != 1 || d.MedianDecisionMS == nil || *d.MedianDecisionMS != 1000 {
		t.Fatalf("decay: %+v", d)
	}
	c := d.LagCurves[0]
	if len(c.Points) != 4 || !near(c.Points[1].Retention, .5) || !near(c.Points[3].Retention, .125) || c.Points[2].Sections != 4 {
		t.Fatalf("curve: %+v", c.Points)
	}
	// ln|ret| = -ln2 * lag exactly: rate ln2, half-life 1 decision = 1000ms, R2 1
	if !near(c.HalfLife.Decisions, 1) || !near(c.HalfLife.MS, 1000) || !near(c.HalfLife.R2, 1) || c.HalfLife.Points != 4 {
		t.Fatalf("half life: %+v", c.HalfLife)
	}
	if len(d.Autocorrelation) != 3 || d.Autocorrelation[0].Sections != 4 || !near(d.Autocorrelation[1].Mean, .25) {
		t.Fatalf("autocorrelation: %+v", d.Autocorrelation)
	}
	if !near(d.AutocorrelationHalfLife.Decisions, 1) {
		t.Fatalf("autocorr half life: %+v", d.AutocorrelationHalfLife)
	}
}

func TestBuildDecaySameDecisionRetention(t *testing.T) {
	groups := [][]Report{
		{decayReport(0, .4, map[int]float64{1: .2}, nil)},
		{decayReport(1000, .2, map[int]float64{1: .1, 2: .05}, nil)},
		{decayReport(2000, .0, nil, nil)}, // no lagged data: not part of any baseline
	}
	col := ColumnAnalysis{Column: "f", Labels: []LabelAnalysis{{Label: "r"}}}
	c := buildDecay(col, groups).LagCurves[0]
	// lag 1: mean(.2,.1)/mean(.4,.2) = .5; lag 2 only has decision 2: .05/.2 = .25; lag 0 covers the 2 lagged decisions
	if !near(c.Points[1].Retention, .5) || !near(c.Points[2].Retention, .25) || c.Points[0].Sections != 2 || !near(c.Points[0].MeanRankIC, .3) {
		t.Fatalf("curve: %+v", c.Points)
	}
	// retention 1, .5, .25 -> exact fit again; and unknown spacing is not 0
	if !near(c.HalfLife.Decisions, 1) {
		t.Fatalf("half life %+v", c.HalfLife)
	}
}

func TestBuildDecayNoFit(t *testing.T) {
	col := ColumnAnalysis{Column: "f", Labels: []LabelAnalysis{{Label: "r"}}}
	mk := func(lags map[int]float64) *LagCurve {
		d := buildDecay(col, [][]Report{{decayReport(0, .2, lags, nil)}, {decayReport(1, .2, lags, nil)}})
		return &d.LagCurves[0]
	}
	// sign flip after lag 1: only lag 0 and 1 share the sign
	c := mk(map[int]float64{1: .1, 2: -.05, 3: -.02})
	if c.HalfLife.Reason != "too-few-points" || c.HalfLife.Decisions != nil || c.HalfLife.MS != nil || c.HalfLife.Points != 2 {
		t.Fatalf("sign flip: %+v", c.HalfLife)
	}
	c = mk(map[int]float64{1: .3, 2: .4})
	if c.HalfLife.Reason != "no-decay" || c.HalfLife.Rate != nil {
		t.Fatalf("growth: %+v", c.HalfLife)
	}
	if mk(map[int]float64{1: .1}).HalfLife.Reason != "too-few-points" {
		t.Fatal("two points fitted")
	}
	if d := buildDecay(col, [][]Report{{decayReport(0, 0, map[int]float64{1: .1, 2: .1}, nil)}}); d.LagCurves[0].HalfLife.Reason != "no-baseline" || d.MedianDecisionMS != nil {
		t.Fatalf("zero baseline: %+v", d.LagCurves[0].HalfLife)
	}
	// negative signal decays too: negating all values gives the same half-life
	neg := map[int]float64{1: -.1, 2: -.05, 3: -.025}
	d := buildDecay(col, [][]Report{{decayReport(0, -.2, neg, nil)}, {decayReport(1, -.2, neg, nil)}})
	if !near(d.LagCurves[0].HalfLife.Decisions, 1) {
		t.Fatalf("negated: %+v", d.LagCurves[0].HalfLife)
	}
}

func TestBuildDecayOldEventsAreNil(t *testing.T) {
	col := ColumnAnalysis{Column: "f", Labels: []LabelAnalysis{{Label: "r"}}}
	if d := buildDecay(col, [][]Report{{decayReport(0, .2, nil, nil)}}); d != nil {
		t.Fatalf("expected nil, got %+v", d)
	}
}
