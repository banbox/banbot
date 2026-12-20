package research

import (
	"math"
	"sort"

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
	// Lag is the HAC lag ceil(horizon/spacing)-1: the number of following decisions whose label window overlaps
	// the one of a decision. Spacing is the median gap between valid decision times. A horizon not longer than the
	// spacing gives 0 (labels start after the decision, so equal values do not overlap). 0 when OverlapKnown is false.
	Lag int `json:"lag"`
	// LagClamped is true when the lag was cut to Samples-1 because the sample is shorter than the overlap.
	LagClamped bool `json:"lag_clamped"`
	// StdErr is the HAC standard error of the mean (population variance, Bartlett weights); null when the overlap is
	// unknown or the variance is zero.
	StdErr *float64 `json:"std_err"`
	// TStat is Mean/StdErr; PValue the two-sided Student-t p-value with EffectiveSamples-1 degrees of freedom
	// (at least 1). Student-t rather than normal because the effective sample can be small.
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
		if p != nil && !math.IsNaN(*p) && !math.IsInf(*p, 0) {
			pts = append(pts, point{s.DecisionTime, *p})
		}
	}
	n := len(pts)
	if n < minICSamples {
		return nil
	}
	sort.SliceStable(pts, func(i, j int) bool { return pts[i].t < pts[j].t })
	values := make([]float64, n)
	gaps := make([]int64, 0, n-1)
	positive := 0
	for i, p := range pts {
		values[i] = p.v
		if p.v > 0 {
			positive++
		}
		if i > 0 && p.t > pts[i-1].t {
			gaps = append(gaps, p.t-pts[i-1].t)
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
		if finite(sk) && finite(ku) {
			out.Skewness, out.ExcessKurtosis = &sk, &ku
		}
	}
	if horizonMS <= 0 || len(gaps) == 0 {
		return out
	}
	sort.Slice(gaps, func(i, j int) bool { return gaps[i] < gaps[j] })
	spacing := gaps[len(gaps)/2]
	if len(gaps)%2 == 0 {
		spacing = (gaps[len(gaps)/2-1] + gaps[len(gaps)/2]) / 2
	}
	if spacing <= 0 {
		spacing = 1
	}
	out.OverlapKnown = true
	out.Lag = int((horizonMS+spacing-1)/spacing) - 1
	if out.Lag > n-1 {
		out.Lag, out.LagClamped = n-1, true
	}
	_, se, err := HACMean(values, out.Lag)
	if popVar == 0 || err != nil || !(se > 0) || !finite(se) {
		return out
	}
	out.StdErr = &se
	t := mean / se
	nEff := math.Min(float64(n), popVar/(se*se))
	out.EffectiveSamples = &nEff
	if finite(t) && finite(nEff) {
		p := twoSidedTP(t, math.Max(nEff-1, 1))
		out.TStat, out.PValue = &t, &p
	}
	return out
}

func finite(x float64) bool { return !math.IsNaN(x) && !math.IsInf(x, 0) }

// twoSidedTP is the two-sided p-value of Student's t with df degrees of freedom.
func twoSidedTP(t, df float64) float64 {
	p := 2 * distuv.StudentsT{Mu: 0, Sigma: 1, Nu: df}.CDF(-math.Abs(t))
	return math.Min(1, math.Max(0, p))
}

// adjustICStats fills the multiple-testing adjusted p-values over every tested column and label of the strategy.
// The composite "score" column is counted like any other: it is a different hypothesis (the combination), and
// counting it keeps the adjustment conservative; Benjamini-Hochberg stays valid under the positive dependence
// between a score and its factors.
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
