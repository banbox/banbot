package research

import (
	"math"
	"sort"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/pkg/stats"
	"github.com/banbox/banbot/pkg/stats/risk"
)

// Factor returns are Fama-MacBeth style: at each decision the label returns of the evaluation instruments are
// regressed on all factor columns at once (each z-scored across the sample, plus an intercept); the slope of a column
// is the return per one standard deviation of its exposure while the other columns are held fixed. The time series
// of slopes is then averaged with a HAC standard error.
//
// This is an in-sample description of how the realized labels line up with the factors, not a causal effect and not
// a forecast. The single-factor IC ignores the other factors, this regression controls for them, so a factor that
// only proxies a correlated one shows a large IC and a small factor return.

const (
	// factorReturnScore is the composite column, a combination of the others and therefore collinear with them.
	factorReturnScore = "score"
	// factorReturnMinCoverage is the share of the label-bearing instruments a column must cover to be regressed.
	// A column that is mostly missing (warmup) would shrink the complete-case sample for all the others, so it is
	// left out of that decision's regression and reported as missing instead.
	factorReturnMinCoverage = 0.5
	// factorReturnObsPerParam is the number of instruments required per regression parameter (incl. intercept).
	factorReturnObsPerParam = 3
)

// FactorReturnSection is one decision's multivariate cross-sectional regression of a label on the factor columns.
// A column that was not regressed (sparse, constant in the sample, or dropped as collinear) has an invalid Coefs entry.
type FactorReturnSection struct {
	Label string
	// Instruments is the number of complete cases the regression used.
	Instruments int
	Intercept   fcore.Numeric
	// Coefs are the returns per one cross-sectional standard deviation of exposure, by factor column.
	Coefs map[string]fcore.Numeric
	// R2 is invalid when the labels are constant; AdjR2 uses the number of independent regressors found.
	R2, AdjR2 fcore.Numeric
}

// FactorReturnAnalysis is the time series of factor returns of one label.
type FactorReturnAnalysis struct {
	Label     string `json:"label"`
	HorizonMS int64  `json:"horizon_ms"`
	// Sections is the number of decisions with a valid regression.
	Sections int `json:"sections"`
	// Lag is the HAC lag: ceil(horizon / median decision spacing) - 1, 0 when the horizon fits the spacing.
	Lag             int      `json:"hac_lag"`
	MeanInstruments float64  `json:"mean_instruments"`
	MeanR2          *float64 `json:"mean_r2"`
	MeanAdjR2       *float64 `json:"mean_adj_r2"`
	MeanIntercept   *float64 `json:"mean_intercept"`
	// DecisionTimes and R2 are aligned with every factor's Returns.
	DecisionTimes []int64               `json:"decision_times"`
	R2            []*float64            `json:"r2"`
	Factors       []FactorReturnSummary `json:"factors"`
}

// FactorReturnSummary is the factor return series of one column and label.
type FactorReturnSummary struct {
	Factor string `json:"factor"`
	// Sections is the number of decisions in which the column was regressed.
	Sections int      `json:"sections"`
	Mean     *float64 `json:"mean"`
	// TStat and PValue test mean == 0 with a Bartlett HAC standard error (two-sided, normal reference).
	TStat  *float64 `json:"t_stat"`
	PValue *float64 `json:"p_value"`
	// IR is mean / standard deviation of the per-decision factor returns.
	IR            *float64 `json:"ir"`
	PositiveShare *float64 `json:"positive_share"`
	// Returns has one entry per DecisionTimes, null where the column was not regressed.
	Returns []*float64 `json:"returns"`
}

// factorReturnSections regresses each visible label on all factor columns jointly. It returns nil when no label has
// a usable sample.
func factorReturnSections(names []string, columns map[string]map[int32]fcore.Numeric, sids []int32, byLabel map[string]map[int32]fcore.Numeric) []FactorReturnSection {
	var factors []string
	for _, name := range names {
		if name != factorReturnScore {
			factors = append(factors, name)
		}
	}
	if len(factors) == 0 || len(byLabel) == 0 {
		return nil
	}
	labels := make([]string, 0, len(byLabel))
	for label := range byLabel {
		labels = append(labels, label)
	}
	sort.Strings(labels)
	var out []FactorReturnSection
	for _, label := range labels {
		if s, ok := factorReturnRegress(label, factors, columns, sids, byLabel[label]); ok {
			out = append(out, s)
		}
	}
	return out
}

func factorReturnRegress(label string, factors []string, columns map[string]map[int32]fcore.Numeric, sids []int32, y map[int32]fcore.Numeric) (FactorReturnSection, bool) {
	labelled := 0
	for _, sid := range sids {
		if valid(y[sid]) {
			labelled++
		}
	}
	var used []string
	for _, name := range factors {
		count := 0
		for _, sid := range sids {
			if valid(y[sid]) && valid(columns[name][sid]) {
				count++
			}
		}
		if labelled > 0 && float64(count) >= factorReturnMinCoverage*float64(labelled) {
			used = append(used, name)
		}
	}
	p := len(used)
	if p == 0 {
		return FactorReturnSection{}, false
	}
	// Complete cases over the retained columns, rows laid out in one slab: [1, z_1..z_p].
	rows := make([][]float64, 0, labelled)
	slab := make([]float64, labelled*(p+1))
	resp := make([]float64, 0, labelled)
	for _, sid := range sids {
		if !valid(y[sid]) {
			continue
		}
		row := slab[len(rows)*(p+1) : (len(rows)+1)*(p+1)]
		row[0] = 1
		ok := true
		for j, name := range used {
			v := columns[name][sid]
			if !valid(v) {
				ok = false
				break
			}
			row[j+1] = v.Value
		}
		if ok {
			rows = append(rows, row)
			resp = append(resp, y[sid].Value)
		}
	}
	n := len(rows)
	// z-score each column; a column without variance cannot be regressed next to the intercept.
	keep := make([]int, 0, p) // indexes into used
	for j := 1; j <= p; j++ {
		mean := 0.0
		for _, row := range rows {
			mean += row[j]
		}
		mean /= float64(max(n, 1))
		ss := 0.0
		for _, row := range rows {
			ss += (row[j] - mean) * (row[j] - mean)
		}
		sd := math.Sqrt(ss / float64(max(n-1, 1)))
		if n < 2 || !stats.IsFinite(sd) || sd <= 1e-12*math.Max(1, math.Abs(mean)) {
			continue
		}
		for _, row := range rows {
			row[j] = (row[j] - mean) / sd
		}
		keep = append(keep, j)
	}
	if len(keep) == 0 || n < factorReturnObsPerParam*(len(keep)+1) {
		return FactorReturnSection{}, false
	}
	// Squeeze out the constant columns in place (rows are views of the slab, so copy within each row).
	if len(keep) < p {
		for _, row := range rows {
			for k, j := range keep {
				row[k+1] = row[j]
			}
		}
	}
	q := len(keep) + 1
	x := make([][]float64, n)
	for i, row := range rows {
		x[i] = row[:q]
	}
	coef, rank, err := risk.LeastSquares(x, resp, nil)
	if err != nil {
		return FactorReturnSection{}, false
	}
	s := FactorReturnSection{Label: label, Instruments: n, Intercept: factorReturnNum(coef[0]), Coefs: make(map[string]fcore.Numeric, len(factors)),
		R2: invalid(), AdjR2: invalid()}
	for _, name := range factors {
		s.Coefs[name] = invalid()
	}
	for k, j := range keep {
		// LeastSquares leaves the coefficient of a dropped dependent column at exactly 0.
		if coef[k+1] != 0 {
			s.Coefs[used[j-1]] = factorReturnNum(coef[k+1])
		}
	}
	ybar := 0.0
	for _, v := range resp {
		ybar += v
	}
	ybar /= float64(n)
	sse, sst, ssq := 0.0, 0.0, 0.0
	for i, row := range x {
		fit := 0.0
		for j, c := range coef {
			fit += c * row[j]
		}
		sse += (resp[i] - fit) * (resp[i] - fit)
		sst += (resp[i] - ybar) * (resp[i] - ybar)
		ssq += resp[i] * resp[i]
	}
	if sst > 1e-20*ssq && n > rank {
		r2 := 1 - sse/sst
		s.R2 = factorReturnNum(r2)
		s.AdjR2 = factorReturnNum(1 - (1-r2)*float64(n-1)/float64(n-rank))
	}
	return s, true
}

// factorReturnLag is ceil(horizon/spacing)-1 for the median spacing of the decision times (sorted), at least 0.
func factorReturnLag(times []int64, horizon int64) int {
	if horizon <= 0 || len(times) < 2 {
		return 0
	}
	gaps := make([]int64, len(times)-1)
	for i := range gaps {
		gaps[i] = times[i+1] - times[i]
	}
	sort.Slice(gaps, func(i, j int) bool { return gaps[i] < gaps[j] })
	d := gaps[len(gaps)/2]
	if len(gaps)%2 == 0 {
		d = (gaps[len(gaps)/2-1] + gaps[len(gaps)/2]) / 2
	}
	if d <= 0 {
		return 0
	}
	return max(0, int((horizon+d-1)/d)-1)
}

// factorReturnTest is the HAC t statistic and two-sided normal p-value of mean zero.
func factorReturnTest(values []float64, lag int) (t, p *float64) {
	if len(values) < 2 {
		return nil, nil
	}
	mean, se, err := HACMean(values, min(lag, len(values)-1))
	if err != nil || se <= 0 || !stats.IsFinite(mean/se) {
		return nil, nil
	}
	tv := mean / se
	pv := math.Erfc(math.Abs(tv) / math.Sqrt2)
	return &tv, &pv
}

func factorReturnPtr(v float64) *float64 {
	if !stats.IsFinite(v) {
		return nil
	}
	return &v
}

func buildFactorReturns(reports []Report, horizons map[string]int64) []FactorReturnAnalysis {
	type point struct {
		time int64
		sec  FactorReturnSection
	}
	byLabel := map[string][]point{}
	for _, r := range reports {
		for _, s := range r.FactorReturns {
			byLabel[s.Label] = append(byLabel[s.Label], point{r.DecisionTime, s})
		}
	}
	labels := make([]string, 0, len(byLabel))
	for label := range byLabel {
		labels = append(labels, label)
	}
	sort.Slice(labels, func(i, j int) bool {
		if hi, hj := horizons[labels[i]], horizons[labels[j]]; hi != hj {
			return hi < hj
		}
		return labels[i] < labels[j]
	})
	out := []FactorReturnAnalysis{}
	for _, label := range labels {
		pts := byLabel[label]
		sort.SliceStable(pts, func(i, j int) bool { return pts[i].time < pts[j].time })
		fa := FactorReturnAnalysis{Label: label, HorizonMS: horizons[label], Sections: len(pts),
			DecisionTimes: make([]int64, len(pts)), R2: make([]*float64, len(pts)), Factors: []FactorReturnSummary{}}
		for i, pt := range pts {
			fa.DecisionTimes[i] = pt.time
		}
		fa.Lag = factorReturnLag(fa.DecisionTimes, fa.HorizonMS)
		var inst, r2, adj, icpt running
		seen := map[string]bool{}
		for i, pt := range pts {
			inst.add(float64(pt.sec.Instruments))
			if valid(pt.sec.R2) {
				r2.add(pt.sec.R2.Value)
				fa.R2[i] = factorReturnPtr(pt.sec.R2.Value)
			}
			if valid(pt.sec.AdjR2) {
				adj.add(pt.sec.AdjR2.Value)
			}
			if valid(pt.sec.Intercept) {
				icpt.add(pt.sec.Intercept.Value)
			}
			for name := range pt.sec.Coefs {
				seen[name] = true
			}
		}
		fa.MeanInstruments = inst.Mean
		fa.MeanR2, fa.MeanAdjR2, fa.MeanIntercept = runningMeanPtr(r2), runningMeanPtr(adj), runningMeanPtr(icpt)
		names := make([]string, 0, len(seen))
		for name := range seen {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			fs := FactorReturnSummary{Factor: name, Returns: make([]*float64, len(pts))}
			var run running
			var series []float64
			positive := 0
			for i, pt := range pts {
				c, ok := pt.sec.Coefs[name]
				if !ok || !valid(c) {
					continue
				}
				fs.Returns[i] = factorReturnPtr(c.Value)
				run.add(c.Value)
				series = append(series, c.Value)
				if c.Value > 0 {
					positive++
				}
			}
			fs.Sections = run.Count
			if run.Count > 0 {
				fs.Mean = factorReturnPtr(run.Mean)
				share := float64(positive) / float64(run.Count)
				fs.PositiveShare = &share
			}
			fs.IR = numPtr(run.ir())
			fs.TStat, fs.PValue = factorReturnTest(series, fa.Lag)
			fa.Factors = append(fa.Factors, fs)
		}
		out = append(out, fa)
	}
	return out
}

func runningMeanPtr(r running) *float64 {
	if r.Count == 0 {
		return nil
	}
	return factorReturnPtr(r.Mean)
}

func factorReturnNum(v float64) fcore.Numeric {
	if !stats.IsFinite(v) {
		return invalid()
	}
	return fcore.Numeric{Value: v, Validity: fcore.Valid}
}
