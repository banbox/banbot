package research

import (
	"fmt"
	"math"
	"math/rand"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
)

func frFixture(n int, seed int64, names ...string) (map[string]map[int32]fcore.Numeric, []int32) {
	rng := rand.New(rand.NewSource(seed))
	cols := map[string]map[int32]fcore.Numeric{}
	sids := make([]int32, n)
	for _, name := range names {
		cols[name] = map[int32]fcore.Numeric{}
	}
	for i := range sids {
		sids[i] = int32(i + 1)
		for _, name := range names {
			cols[name][sids[i]] = number(rng.NormFloat64()*3 + 7)
		}
	}
	return cols, sids
}

// frZ is the sample z-score (n-1 denominator) of a column over sids.
func frZ(col map[int32]fcore.Numeric, sids []int32) map[int32]float64 {
	mean := 0.0
	for _, s := range sids {
		mean += col[s].Value
	}
	mean /= float64(len(sids))
	ss := 0.0
	for _, s := range sids {
		ss += (col[s].Value - mean) * (col[s].Value - mean)
	}
	sd := math.Sqrt(ss / float64(len(sids)-1))
	out := map[int32]float64{}
	for _, s := range sids {
		out[s] = (col[s].Value - mean) / sd
	}
	return out
}

func frLabel(sids []int32, f func(sid int32) float64) map[string]map[int32]fcore.Numeric {
	y := map[int32]fcore.Numeric{}
	for _, s := range sids {
		y[s] = number(f(s))
	}
	return map[string]map[int32]fcore.Numeric{"fwd": y}
}

func frNear(t *testing.T, what string, got fcore.Numeric, want, tol float64) {
	t.Helper()
	if !valid(got) || math.Abs(got.Value-want) > tol {
		t.Fatalf("%s = %+v, want %v", what, got, want)
	}
}

func TestFactorReturnsRecoverCoefficients(t *testing.T) {
	cols, sids := frFixture(60, 1, "a", "b", "score")
	z1, z2 := frZ(cols["a"], sids), frZ(cols["b"], sids)
	// y = 0.01 + 0.02*z1 - 0.03*z2 exactly, so the fit is perfect.
	byLabel := frLabel(sids, func(s int32) float64 { return 0.01 + 0.02*z1[s] - 0.03*z2[s] })
	got := factorReturnSections([]string{"a", "b", "score"}, cols, sids, byLabel)
	if len(got) != 1 || got[0].Label != "fwd" || got[0].Instruments != 60 {
		t.Fatalf("%+v", got)
	}
	s := got[0]
	frNear(t, "intercept", s.Intercept, 0.01, 1e-12)
	frNear(t, "a", s.Coefs["a"], 0.02, 1e-12)
	frNear(t, "b", s.Coefs["b"], -0.03, 1e-12)
	frNear(t, "r2", s.R2, 1, 1e-12)
	if _, ok := s.Coefs["score"]; ok {
		t.Fatal("score column regressed")
	}
	// Negating a factor negates its coefficient only.
	neg := map[string]map[int32]fcore.Numeric{"a": {}, "b": cols["b"]}
	for sid, v := range cols["a"] {
		neg["a"][sid] = number(-v.Value)
	}
	n := factorReturnSections([]string{"a", "b"}, neg, sids, byLabel)[0]
	frNear(t, "neg a", n.Coefs["a"], -0.02, 1e-12)
	frNear(t, "neg b", n.Coefs["b"], -0.03, 1e-12)
}

func TestFactorReturnsControlForCorrelatedFactor(t *testing.T) {
	cols, sids := frFixture(80, 2, "a", "noise")
	cols["b"] = map[int32]fcore.Numeric{}
	for _, s := range sids { // b is mostly a
		cols["b"][s] = number(0.9*cols["a"][s].Value + 0.3*cols["noise"][s].Value)
	}
	delete(cols, "noise")
	z1 := frZ(cols["a"], sids)
	byLabel := frLabel(sids, func(s int32) float64 { return 0.05 * z1[s] })
	s := factorReturnSections([]string{"a", "b"}, cols, sids, byLabel)[0]
	frNear(t, "a", s.Coefs["a"], 0.05, 1e-10)
	frNear(t, "b", s.Coefs["b"], 0, 1e-10)
	// Alone, b would pick up a large share of the effect through its correlation with a.
	alone := factorReturnSections([]string{"b"}, cols, sids, byLabel)[0]
	if alone.Coefs["b"].Value < 0.04 {
		t.Fatalf("single-factor slope %v should absorb a's effect", alone.Coefs["b"])
	}
}

func TestFactorReturnsCollinearColumnReportedMissing(t *testing.T) {
	cols, sids := frFixture(50, 3, "a", "b")
	cols["c"] = cols["a"] // duplicate of a
	z1, z2 := frZ(cols["a"], sids), frZ(cols["b"], sids)
	byLabel := frLabel(sids, func(s int32) float64 { return 0.02*z1[s] + 0.01*z2[s] })
	s := factorReturnSections([]string{"a", "b", "c"}, cols, sids, byLabel)[0]
	frNear(t, "a", s.Coefs["a"], 0.02, 1e-12)
	frNear(t, "b", s.Coefs["b"], 0.01, 1e-12)
	if valid(s.Coefs["c"]) {
		t.Fatalf("duplicate column reported as %+v, want missing", s.Coefs["c"])
	}
}

// A factor that explains nothing next to another one earned exactly 0: not its rounding error, and not "dropped".
func TestFactorReturnsZeroCoefficientIsValid(t *testing.T) {
	cols, sids := frFixture(40, 3, "a", "b")
	byLabel := frLabel(sids, func(s int32) float64 { return .01 * cols["a"][s].Value })
	for _, s := range factorReturnSections([]string{"a", "b"}, cols, sids, byLabel) {
		if c := s.Coefs["b"]; !valid(c) || c.Value != 0 || !valid(s.Coefs["a"]) {
			t.Fatalf("%+v", s.Coefs)
		}
	}
}

func TestFactorReturnsSampleRules(t *testing.T) {
	cols, sids := frFixture(40, 4, "a", "b", "sparse", "flat")
	z1 := frZ(cols["a"], sids)
	for i, s := range sids {
		cols["flat"][s] = number(5)
		if i >= 10 { // 25% coverage
			cols["sparse"][s] = fcore.Numeric{Validity: fcore.Missing}
		}
	}
	byLabel := frLabel(sids, func(s int32) float64 { return 0.1 * z1[s] })
	s := factorReturnSections([]string{"a", "b", "flat", "sparse"}, cols, sids, byLabel)[0]
	if s.Instruments != 40 || valid(s.Coefs["sparse"]) || valid(s.Coefs["flat"]) || !valid(s.Coefs["a"]) || !valid(s.Coefs["b"]) {
		t.Fatalf("%+v", s)
	}
	// Three parameters need at least 9 complete cases; 8 instruments are too few.
	small, ids := frFixture(8, 5, "a", "b")
	if got := factorReturnSections([]string{"a", "b"}, small, ids, frLabel(ids, func(s int32) float64 { return float64(s) })); got != nil {
		t.Fatalf("too few instruments: %+v", got)
	}
	if factorReturnSections([]string{"a"}, cols, sids, nil) != nil || factorReturnSections([]string{"score"}, cols, sids, byLabel) != nil {
		t.Fatal("nothing to regress must be nil")
	}
	// Constant labels have no R2.
	flat := frLabel(sids, func(int32) float64 { return 0.2 })
	if s := factorReturnSections([]string{"a"}, cols, sids, flat)[0]; valid(s.R2) {
		t.Fatalf("R2 of constant label: %+v", s.R2)
	}
}

func TestOverlapLagAndHACTTest(t *testing.T) {
	times := []int64{0, 10, 20, 30, 40}
	for horizon, want := range map[int64]int{10: 0, 11: 1, 30: 2, 35: 3} {
		if got, ok := overlapLag(times, horizon); got != want || !ok {
			t.Fatalf("horizon %d lag %d want %d", horizon, got, want)
		}
	}
	if _, ok := overlapLag(times, 0); ok {
		t.Fatal("unknown horizon has no known overlap")
	}
	// Five pairs of 1,3: mean 2, population variance 1, se = sqrt(1/10), t = 2*sqrt(10), all 10 samples effective.
	values := []float64{1, 3, 1, 3, 1, 3, 1, 3, 1, 3}
	got, ok := hacTTest(values, 0)
	if !ok || math.Abs(got.t-2*math.Sqrt(10)) > 1e-12 || math.Abs(got.effective-10) > 1e-9 || got.p <= 0 || got.p > 1e-3 {
		t.Fatalf("%+v %v", got, ok)
	}
	if _, ok := hacTTest(values, 1); ok {
		t.Fatal("five independent windows tested")
	}
	// The analysis reports the same test.
	var reports []Report
	for i, v := range values {
		reports = append(reports, Report{DecisionTime: int64(10 * (i + 1)), FactorReturns: []FactorReturnSection{{Label: "l", Coefs: map[string]fcore.Numeric{"a": number(v)}}}})
	}
	if f := buildFactorReturns(reports, map[string]int64{"l": 10})[0].Factors[0]; f.TStat == nil || *f.TStat != got.t || *f.PValue != got.p {
		t.Fatalf("%+v", f)
	}
}

func TestBuildFactorReturns(t *testing.T) {
	mk := func(at int64, label string, a float64, aMissing bool, r2 float64) Report {
		c := map[string]fcore.Numeric{"a": number(a), "b": number(-1)}
		if aMissing {
			c["a"] = invalid()
		}
		return Report{DecisionTime: at, FactorReturns: []FactorReturnSection{{Label: label, Instruments: 30, Intercept: number(0), Coefs: c, R2: number(r2), AdjR2: number(r2 - .1)}}}
	}
	reports := []Report{mk(20, "long", 3, false, .5), mk(0, "long", 1, false, .1), mk(10, "long", 2, false, .3), mk(10, "short", 1, true, .2), mk(0, "short", -1, false, .0)}
	got := buildFactorReturns(reports, map[string]int64{"short": 10, "long": 20})
	if len(got) != 2 || got[0].Label != "short" || got[1].Label != "long" {
		t.Fatalf("%+v", got)
	}
	l := got[1]
	if l.Sections != 3 || l.Lag != 1 || l.DecisionTimes[0] != 0 || l.DecisionTimes[2] != 20 || math.Abs(*l.MeanR2-.3) > 1e-12 || l.MeanInstruments != 30 {
		t.Fatalf("%+v", l)
	}
	a := l.Factors[0]
	// Three decisions are too few to test.
	if a.Factor != "a" || a.Sections != 3 || *a.Mean != 2 || *a.IR != 2 || *a.PositiveShare != 1 || a.TStat != nil {
		t.Fatalf("%+v", a)
	}
	b := l.Factors[1]
	if b.IR != nil || *b.Mean != -1 || *b.PositiveShare != 0 {
		t.Fatalf("constant series: %+v", b)
	}
	s := got[0].Factors[0]
	if s.Sections != 1 || s.Returns[0] == nil || *s.Returns[0] != -1 || s.Returns[1] != nil || s.TStat != nil {
		t.Fatalf("missing coefficient: %+v", s)
	}
	if out := buildFactorReturns([]Report{{DecisionTime: 1}}, nil); out == nil || len(out) != 0 {
		t.Fatal("old events must give an empty, non-nil list")
	}
}

func BenchmarkFactorReturnSections(b *testing.B) {
	names := make([]string, 10)
	for i := range names {
		names[i] = fmt.Sprintf("f%d", i)
	}
	cols, sids := frFixture(500, 9, names...)
	byLabel := frLabel(sids, func(s int32) float64 { return float64(s%17) * 0.001 })
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if factorReturnSections(names, cols, sids, byLabel) == nil {
			b.Fatal("nil")
		}
	}
}
