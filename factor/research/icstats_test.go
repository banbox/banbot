package research

import (
	"math"
	"math/rand"
	"testing"
)

func icSeries(values []float64, stepMS int64) []SectionResult {
	out := make([]SectionResult, len(values))
	for i := range values {
		v := values[i]
		out[i] = SectionResult{DecisionTime: int64(i+1) * stepMS, IC: &v, RankIC: &v}
	}
	return out
}

// maSeries is x_i = 0.05 + sum_{j<=q} e_{i-j}/(q+1), whose autocorrelation is positive up to lag q.
func maSeries(n, q int, seed int64) []float64 {
	r := rand.New(rand.NewSource(seed))
	e := make([]float64, n+q)
	for i := range e {
		e[i] = r.NormFloat64()
	}
	x := make([]float64, n)
	for i := range x {
		for j := 0; j <= q; j++ {
			x[i] += e[i+q-j] / float64(q+1)
		}
		x[i] += 0.05
	}
	return x
}

func naiveT(x []float64) float64 {
	var m float64
	for _, v := range x {
		m += v
	}
	m /= float64(len(x))
	var s float64
	for _, v := range x {
		s += (v - m) * (v - m)
	}
	return m / math.Sqrt(s/float64(len(x))/float64(len(x)))
}

func TestICStatsOverlapShrinksT(t *testing.T) {
	x := maSeries(400, 4, 7)
	// horizon = 5 spacings -> lag 4
	st := icStats(icSeries(x, 1000), 5000, false)
	if st == nil || st.Lag != 4 || !st.OverlapKnown || st.TStat == nil {
		t.Fatalf("unexpected %+v", st)
	}
	if math.Abs(*st.TStat) >= math.Abs(naiveT(x)) {
		t.Fatalf("HAC |t| %v should be below naive %v", *st.TStat, naiveT(x))
	}
	if *st.EffectiveSamples >= float64(st.Samples) {
		t.Fatalf("effective samples %v", *st.EffectiveSamples)
	}
}

func TestICStatsLagZeroEqualsNaive(t *testing.T) {
	x := maSeries(100, 3, 3)
	for _, h := range []int64{1000, 500} { // H == D and H < D give no overlap
		st := icStats(icSeries(x, 1000), h, false)
		if st.Lag != 0 || math.Abs(*st.TStat-naiveT(x)) > 1e-9 {
			t.Fatalf("h=%d lag %d t %v naive %v", h, st.Lag, *st.TStat, naiveT(x))
		}
		if math.Abs(*st.EffectiveSamples-100) > 1e-6 {
			t.Fatalf("effective %v", *st.EffectiveSamples)
		}
	}
	// H slightly above D overlaps by one decision.
	if st := icStats(icSeries(x, 1000), 1001, false); st.Lag != 1 {
		t.Fatalf("lag %d", st.Lag)
	}
}

func TestICStatsHandNumbers(t *testing.T) {
	// 10 values: 1,-1 alternating five times -> mean 0, population variance 1, sample var 10/9, 5 positives.
	x := []float64{1, -1, 1, -1, 1, -1, 1, -1, 1, -1}
	st := icStats(icSeries(x, 10), 10, false)
	if st.Mean != 0 || st.PositiveShare != 0.5 || math.Abs(st.Std-math.Sqrt(10.0/9)) > 1e-12 {
		t.Fatalf("%+v", st)
	}
	// m3 = 0 -> skew 0; m4/m2^2 = 1 -> excess kurtosis -2.
	if math.Abs(*st.Skewness) > 1e-12 || math.Abs(*st.ExcessKurtosis+2) > 1e-12 {
		t.Fatalf("skew %v kurt %v", *st.Skewness, *st.ExcessKurtosis)
	}
	// SE = sqrt(1/10), t = 0, p = 1.
	if math.Abs(*st.StdErr-math.Sqrt(0.1)) > 1e-12 || *st.TStat != 0 || math.Abs(*st.PValue-1) > 1e-9 {
		t.Fatalf("%+v", st)
	}
}

func TestTwoSidedTP(t *testing.T) {
	// df=1 (Cauchy): p = 1-2/pi*atan|t|; df=2: p = 1-|t|/sqrt(t^2+2).
	for _, tt := range []float64{0.5, 1, 2.5, -3} {
		if got, want := twoSidedTP(tt, 1), 1-2/math.Pi*math.Atan(math.Abs(tt)); math.Abs(got-want) > 1e-9 {
			t.Fatalf("df1 t=%v %v %v", tt, got, want)
		}
		if got, want := twoSidedTP(tt, 2), 1-math.Abs(tt)/math.Sqrt(tt*tt+2); math.Abs(got-want) > 1e-9 {
			t.Fatalf("df2 t=%v %v %v", tt, got, want)
		}
	}
}

func TestICStatsEdgeCases(t *testing.T) {
	x := maSeries(50, 0, 1)
	// negating the series negates mean and t, keeps p.
	neg := make([]float64, len(x))
	for i, v := range x {
		neg[i] = -v
	}
	a, b := icStats(icSeries(x, 10), 30, false), icStats(icSeries(neg, 10), 30, false)
	if math.Abs(*a.TStat+*b.TStat) > 1e-9 || math.Abs(*a.PValue-*b.PValue) > 1e-12 || math.Abs(*a.Skewness+*b.Skewness) > 1e-9 {
		t.Fatalf("%+v %+v", a, b)
	}
	// too few samples
	if icStats(icSeries(x[:minICSamples-1], 10), 10, false) != nil {
		t.Fatal("expected nil")
	}
	// missing values are skipped and do not count
	s := icSeries(x, 10)
	for i := 0; i < 45; i++ {
		s[i].IC = nil
	}
	if icStats(s, 10, false) != nil {
		t.Fatal("expected nil with 5 valid")
	}
	if st := icStats(s, 10, true); st == nil || st.Samples != 50 {
		t.Fatalf("rank series is independent: %+v", st)
	}
	// unknown horizon: descriptive only
	if st := icStats(icSeries(x, 10), 0, false); st.OverlapKnown || st.TStat != nil || st.PValue != nil || st.StdErr != nil || st.Skewness == nil {
		t.Fatalf("%+v", st)
	}
	// constant series: zero variance, t and p null, skew null
	c := make([]float64, 20)
	for i := range c {
		c[i] = 0.1
	}
	if st := icStats(icSeries(c, 10), 10, false); st.TStat != nil || st.PValue != nil || st.Skewness != nil || st.PositiveShare != 1 {
		t.Fatalf("%+v", st)
	}
	// Too few non-overlapping windows: 20 decisions with lag 1 are 10 windows (tested), with lag 2 only 6 (not tested).
	if st := icStats(icSeries(x[:20], 10), 20, false); st.Lag != 1 || st.PValue == nil {
		t.Fatalf("%+v", st)
	}
	if st := icStats(icSeries(x[:20], 10), 30, false); st.Lag != 2 || !st.OverlapKnown || st.StdErr != nil || st.PValue != nil {
		t.Fatalf("%+v", st)
	}
}

func TestAdjustICStatsBH(t *testing.T) {
	mk := func(p float64) *ICStats { return &ICStats{PValue: &p} }
	a, b, c, d := mk(0.01), mk(0.04), mk(0.03), mk(0.5)
	rk := mk(0.02)
	out := &StrategyAnalysis{Columns: []ColumnAnalysis{
		{Column: "f1", Labels: []LabelAnalysis{{ICStats: a, RankICStats: rk}, {ICStats: b}}},
		{Column: "score", Labels: []LabelAnalysis{{ICStats: c}, {ICStats: d}, {ICStats: &ICStats{}}}},
	}}
	adjustICStats(out)
	// sorted 0.01,0.03,0.04,0.5 with m=4: raw 0.04, 0.06, 0.0533, 0.5 -> monotone from the top: 0.04, 0.0533, 0.0533, 0.5
	want := map[*ICStats]float64{a: 0.04, c: 0.16 / 3, b: 0.16 / 3, d: 0.5, rk: 0.02}
	for st, w := range want {
		if st.AdjustedP == nil || math.Abs(*st.AdjustedP-w) > 1e-12 {
			t.Fatalf("p %v adjusted %v want %v", *st.PValue, st.AdjustedP, w)
		}
	}
	if out.Columns[1].Labels[2].ICStats.AdjustedP != nil {
		t.Fatal("untested pair must stay null")
	}
}

// Pure noise must be rejected at about the nominal 5%, also with overlapping labels and a persistent factor, where a
// Bartlett estimate at the bare overlap lag rejects 14-17%.
func TestICStatsCalibration(t *testing.T) {
	const seeds, instruments = 400, 30
	for _, c := range []struct {
		decisions, horizon int
		rho                float64
	}{{60, 1, .8}, {60, 5, .8}, {100, 5, .8}, {200, 5, 0}, {200, 5, .8}} {
		rejected := 0
		for seed := range seeds {
			rng := rand.New(rand.NewSource(int64(seed*7919 + c.decisions)))
			returns := make([][]float64, c.decisions+c.horizon)
			for i := range returns {
				returns[i] = make([]float64, instruments)
				for s := range returns[i] {
					returns[i][s] = rng.NormFloat64()
				}
			}
			x, ics := make([]float64, instruments), make([]float64, c.decisions)
			for s := range x {
				x[s] = rng.NormFloat64()
			}
			points := make([]pair, instruments)
			for i := range ics {
				for s := range x {
					x[s] = c.rho*x[s] + math.Sqrt(1-c.rho*c.rho)*rng.NormFloat64()
					y := 0.0
					for k := range c.horizon {
						y += returns[i+k][s]
					}
					points[s] = pair{int32(s), x[s], y}
				}
				ics[i] = correlation(points, false).Value
			}
			if st := icStats(icSeries(ics, 10), int64(10*c.horizon), false); *st.PValue < .05 {
				rejected++
			}
		}
		share := float64(rejected) / seeds
		t.Logf("%+v: %.1f%%", c, 100*share)
		if share < .02 || share > .09 {
			t.Errorf("%+v: %.1f%% of pure noise rejected at 5%%", c, 100*share)
		}
	}
}
