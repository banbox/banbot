package research

import (
	"math"
	"sort"

	"github.com/banbox/banbot/pkg/stats"
	"gonum.org/v1/gonum/stat/distuv"
)

// minICSamples is the fewest valid per-decision ICs that are tested. Below it the standard error, skewness and
// kurtosis are too noisy to report.
const minICSamples = 10

// ICStats tests the mean of one per-decision IC (or rank IC) series. Consecutive decisions whose label windows
// overlap make the ICs autocorrelated, so the standard error is the Newey-West (Bartlett) HAC one, not sigma/sqrt(n).
type ICStats struct {
	// Samples is the number of decisions with a valid IC.
	Samples int `json:"samples"`
	// Mean is the mean IC, the tested quantity.
	Mean float64 `json:"mean"`
	// OverlapKnown is false for events written without the label horizon; the overlap, hence the HAC lag, is then
	// unknown and TStat, PValue and AdjustedP are null rather than a naive, possibly overstated, test.
	OverlapKnown bool `json:"overlap_known"`
	// Lag is the overlap lag ceil(horizon/spacing)-1: the number of following decisions whose label window overlaps
	// the one of a decision. Spacing is the median gap between valid decision times. A horizon not longer than the
	// spacing gives 0 (labels start after the decision, so equal values do not overlap). 0 when OverlapKnown is false.
	Lag int `json:"lag"`
	// StdErr is the standard error of the mean: naive without overlap, else Newey-West with bandwidth 2*(Lag+1), see hacTTest. It is null, with TStat
	// and PValue, when the overlap is unknown, the variance is zero, or the series spans fewer than minICSamples
	// non-overlapping label windows (Samples/(Lag+1)): with so few the estimate is biased low and would report
	// significance that is not there.
	StdErr *float64 `json:"std_err"`
	// TStat is Mean/StdErr; PValue the two-sided Student-t p-value with Samples-1 degrees of freedom, with overlap
	// Samples/(2*(Lag+1)).
	TStat  *float64 `json:"t_stat"`
	PValue *float64 `json:"p_value"`
	// EffectiveSamples is Samples times the naive over the HAC variance, capped at Samples: how many independent
	// decisions the series is worth.
	EffectiveSamples *float64 `json:"effective_samples"`
	// Std is the sample (n-1) standard deviation of the series.
	Std float64 `json:"std"`
	// Skewness and ExcessKurtosis are the moment estimators m3/m2^1.5 and m4/m2^2-3; null for a constant series.
	Skewness       *float64 `json:"skewness"`
	ExcessKurtosis *float64 `json:"excess_kurtosis"`
	// PositiveShare is the share of ICs above zero.
	PositiveShare float64 `json:"positive_share"`
	// AdjustedP is the Benjamini-Hochberg adjusted PValue (false discovery rate). The family is every column
	// (the composite "score" included) and label of this strategy with a PValue, separately for IC and rank IC.
	// It does not cover parameter or strategy trials outside this run (see TrialLedger), so it understates the
	// true selection bias. Null when PValue is null.
	AdjustedP *float64 `json:"adjusted_p"`
}

// icStats summarizes the IC (or rank IC) series of one label; nil when it cannot be tested.
func icStats(series []SectionResult, horizonMS int64, rank bool) *ICStats {
	type point struct {
		t int64
		v float64
	}
	pts := make([]point, 0, len(series))
	for _, s := range series {
		p := s.IC
		if rank {
			p = s.RankIC
		}
		if p != nil && stats.IsFinite(*p) {
			pts = append(pts, point{s.DecisionTime, *p})
		}
	}
	n := len(pts)
	if n < minICSamples {
		return nil
	}
	sort.SliceStable(pts, func(i, j int) bool { return pts[i].t < pts[j].t })
	values := make([]float64, n)
	times := make([]int64, n)
	positive := 0
	for i, p := range pts {
		values[i], times[i] = p.v, p.t
		if p.v > 0 {
			positive++
		}
	}
	out := &ICStats{Samples: n, PositiveShare: float64(positive) / float64(n)}
	var sum float64
	for _, v := range values {
		sum += v
	}
	mean := sum / float64(n)
	out.Mean = mean
	var m2, m3, m4 float64
	for _, v := range values {
		d := v - mean
		m2 += d * d
		m3 += d * d * d
		m4 += d * d * d * d
	}
	out.Std = math.Sqrt(m2 / float64(n-1))
	popVar := m2 / float64(n)
	// Rounding noise of a constant series is not variance.
	if math.Sqrt(popVar) <= 1e-12*math.Abs(mean) {
		popVar = 0
	}
	if popVar > 0 {
		sk, ku := (m3/float64(n))/math.Pow(popVar, 1.5), (m4/float64(n))/(popVar*popVar)-3
		if stats.IsFinite(sk) && stats.IsFinite(ku) {
			out.Skewness, out.ExcessKurtosis = &sk, &ku
		}
	}
	if out.Lag, out.OverlapKnown = overlapLag(times, horizonMS); !out.OverlapKnown || popVar == 0 {
		return out
	}
	if t, ok := hacTTest(values, out.Lag); ok {
		out.StdErr, out.TStat, out.PValue, out.EffectiveSamples = &t.se, &t.t, &t.p, &t.effective
	}
	return out
}

// overlapLag is the overlap lag ceil(horizon/spacing)-1 for the median spacing of the ascending decision times; false when
// the horizon or the spacing is unknown.
func overlapLag(times []int64, horizonMS int64) (int, bool) {
	spacing := medianSpacing(times)
	if horizonMS <= 0 || spacing == nil || *spacing <= 0 {
		return 0, false
	}
	return int((horizonMS+*spacing-1) / *spacing) - 1, true
}

type hacTest struct{ se, t, p, effective float64 }

// hacTTest tests mean == 0 for a series whose neighbors overlap over lag steps. Without overlap it is the plain t-test
// with n-1 degrees of freedom. With overlap the Bartlett weights at the bare lag shrink real autocovariances and
// reject noise two to three times too often, so the bandwidth is twice the label window (2*(lag+1)), the variance is scaled by
// n/(n-bandwidth) and the degrees of freedom are n/bandwidth (TestICStatsCalibration). It is not ok with fewer than
// minICSamples non-overlapping windows or without variance.
func hacTTest(values []float64, lag int) (hacTest, bool) {
	n := len(values)
	if n/(lag+1) < minICSamples {
		return hacTest{}, false
	}
	mean, naive, err := HACMean(values, 0)
	if err != nil || naive <= noiseFloor*math.Abs(mean) {
		return hacTest{}, false
	}
	se, df := naive, float64(n-1)
	if lag > 0 {
		bandwidth := 2 * (lag + 1)
		if _, se, err = HACMean(values, bandwidth); err != nil {
			return hacTest{}, false
		}
		se *= math.Sqrt(float64(n) / float64(n-bandwidth))
		df = float64(n) / float64(bandwidth)
	}
	if se <= 0 || !stats.IsFinite(mean/se) {
		return hacTest{}, false
	}
	t := mean / se
	return hacTest{se: se, t: t, p: twoSidedTP(t, df), effective: float64(n) * min(1, naive*naive/(se*se))}, true
}

// twoSidedTP is the two-sided p-value of Student's t with df degrees of freedom.
func twoSidedTP(t, df float64) float64 {
	p := 2 * distuv.StudentsT{Mu: 0, Sigma: 1, Nu: df}.CDF(-math.Abs(t))
	return math.Min(1, math.Max(0, p))
}

// adjustICStats fills the multiple-testing adjusted p-values over every tested column and label of the strategy.
// The composite "score" column is counted like any other: it is a different hypothesis (the combination), and
// Benjamini-Hochberg stays valid under the positive dependence between a score and its factors.
func adjustICStats(out *StrategyAnalysis) {
	for _, rank := range []bool{false, true} {
		var family []*ICStats
		for ci := range out.Columns {
			for li := range out.Columns[ci].Labels {
				la := &out.Columns[ci].Labels[li]
				st := la.ICStats
				if rank {
					st = la.RankICStats
				}
				if st != nil {
					st.AdjustedP = nil
					if st.PValue != nil {
						family = append(family, st)
					}
				}
			}
		}
		// Stable on the column/label order, so ties adjust deterministically.
		sort.SliceStable(family, func(i, j int) bool { return *family[i].PValue < *family[j].PValue })
		m := len(family)
		next := 1.0
		for i := m - 1; i >= 0; i-- {
			next = math.Min(next, *family[i].PValue*float64(m)/float64(i+1))
			adj := next
			family[i].AdjustedP = &adj
		}
	}
}
