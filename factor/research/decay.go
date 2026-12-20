package research

import (
	"math"
	"sort"

	fcore "github.com/banbox/banbot/factor/core"
)

// LaggedColumns are the factor columns frozen Lag decisions before the evaluated one.
type LaggedColumns struct {
	Lag     int
	Columns map[string]map[int32]fcore.Numeric
}

// LagIC is the IC of the factor value Lag decisions old against the current label.
type LagIC struct {
	Lag, Pairs int
	IC, RankIC fcore.Numeric
}

// LagValue is a per-lag statistic.
type LagValue struct {
	Lag   int
	Value fcore.Numeric
}

// DecayAnalysis describes how fast the factor loses its predictive power when executed late (lag, in decisions).
// It is built only from the lagged IC and autocorrelation recorded in the reports; the IC of longer label horizons
// is deliberately not fitted: a longer cumulative return is not the same signal decaying.
type DecayAnalysis struct {
	// LagCurves has one curve per label with lagged data, ordered like the column's labels.
	LagCurves []LagCurve `json:"lag_curves"`
	// Autocorrelation is the mean cross-sectional rank autocorrelation between the factor and its value lag decisions
	// earlier, each decision counted once. Lag 0 is 1 by definition.
	Autocorrelation []AutocorrPoint `json:"autocorrelation"`
	// AutocorrelationHalfLife is the exponential half-life of the autocorrelation curve.
	AutocorrelationHalfLife HalfLife `json:"autocorrelation_half_life"`
	// MedianDecisionMS is the median spacing of decision times; null with fewer than two decisions.
	MedianDecisionMS *int64 `json:"median_decision_ms"`
}

// LagCurve is the lagged IC of one label. Lag 0 is the unlagged factor on the decisions that have lagged data.
type LagCurve struct {
	Label     string     `json:"label"`
	HorizonMS int64      `json:"horizon_ms"`
	Points    []LagPoint `json:"points"`
	// HalfLife fits retention by lag: how many decisions of delay halve the rank IC.
	HalfLife HalfLife `json:"half_life"`
}

// LagPoint is the mean IC of the factor frozen Lag decisions earlier. Sections counts the decisions with a valid
// rank IC at this lag. Retention is the mean rank IC at this lag divided by the mean rank IC at lag 0 over the same
// decisions (both valid), so the early decisions without a lagged value do not mix into the ratio; null when that
// baseline is 0 or empty.
type LagPoint struct {
	Lag        int      `json:"lag"`
	Sections   int      `json:"sections"`
	MeanIC     *float64 `json:"mean_ic"`
	MeanRankIC *float64 `json:"mean_rank_ic"`
	Retention  *float64 `json:"retention"`
}

// AutocorrPoint is the mean rank autocorrelation at one lag.
type AutocorrPoint struct {
	Lag      int      `json:"lag"`
	Sections int      `json:"sections"`
	Mean     *float64 `json:"mean"`
}

// HalfLife is an exponential fit value ~ exp(-Rate*lag), by least squares of ln|value| on lag over the points of the
// same sign as lag 0 (lag 0 included, at least 3 points, Rate > 0). Decisions is ln2/Rate in lags; MS multiplies it by
// the median decision spacing when known. When no fit is possible all numbers are null and Reason says why:
// "too-few-points", "no-baseline" (lag 0 is 0 or missing) or "no-decay" (the fitted rate is not positive).
type HalfLife struct {
	Decisions *float64 `json:"decisions"`
	MS        *float64 `json:"ms"`
	Rate      *float64 `json:"rate"`
	R2        *float64 `json:"r2"`
	Points    int      `json:"points"`
	Reason    string   `json:"reason,omitempty"`
}

func lagICs(column string, sids []int32, returns map[int32]fcore.Numeric, lagged []LaggedColumns) []LagIC {
	var out []LagIC
	for _, l := range lagged {
		values, ok := l.Columns[column]
		if !ok {
			continue
		}
		p := paired(sids, values, returns)
		out = append(out, LagIC{Lag: l.Lag, Pairs: len(p), IC: correlation(p, false), RankIC: correlation(p, true)})
	}
	return out
}

func lagAutocorrelations(column string, sids []int32, values map[int32]fcore.Numeric, lagged []LaggedColumns) []LagValue {
	var out []LagValue
	for _, l := range lagged {
		old, ok := l.Columns[column]
		if !ok {
			continue
		}
		out = append(out, LagValue{Lag: l.Lag, Value: correlation(paired(sids, old, values), true)})
	}
	return out
}

type lagAcc struct {
	ic, rank          running // over the decisions with a valid value at this lag
	sameLag, sameBase running // rank IC at the lag and at lag 0 over the decisions where both are valid
	autocorr          running
}

// buildDecay summarizes one column; groups are the reports per decision time.
func buildDecay(col ColumnAnalysis, groups [][]Report) *DecayAnalysis {
	labels := map[string]bool{}
	for _, la := range col.Labels {
		labels[la.Label] = true
	}
	lagAccs := map[string]map[int]*lagAcc{}
	// lag-0 IC and rank IC over the decisions that have any lagged value
	baseIC, baseRank := map[string]*running{}, map[string]*running{}
	autocorr := map[int]*running{}
	var times []int64
	for _, group := range groups {
		times = append(times, group[0].DecisionTime)
		counted := false
		for _, r := range group {
			m, ok := r.Columns[col.Column]
			if !ok {
				continue
			}
			if !counted && len(m.LagAutocorrelation) > 0 {
				counted = true
				for _, v := range m.LagAutocorrelation {
					if f := numPtr(v.Value); f != nil {
						if autocorr[v.Lag] == nil {
							autocorr[v.Lag] = &running{}
						}
						autocorr[v.Lag].add(*f)
					}
				}
			}
			for label, lm := range m.Labels {
				if !labels[label] || len(lm.LagIC) == 0 {
					continue
				}
				if lagAccs[label] == nil {
					lagAccs[label] = map[int]*lagAcc{}
					baseIC[label], baseRank[label] = &running{}, &running{}
				}
				if f := numPtr(lm.IC); f != nil {
					baseIC[label].add(*f)
				}
				zero := numPtr(lm.RankIC)
				if zero != nil {
					baseRank[label].add(*zero)
				}
				for _, li := range lm.LagIC {
					a := lagAccs[label][li.Lag]
					if a == nil {
						a = &lagAcc{}
						lagAccs[label][li.Lag] = a
					}
					f, rank := numPtr(li.IC), numPtr(li.RankIC)
					if f != nil {
						a.ic.add(*f)
					}
					if rank != nil {
						a.rank.add(*rank)
						if zero != nil {
							a.sameLag.add(*rank)
							a.sameBase.add(*zero)
						}
					}
				}
			}
		}
	}
	if len(lagAccs) == 0 && len(autocorr) == 0 {
		return nil
	}
	out := &DecayAnalysis{LagCurves: []LagCurve{}, Autocorrelation: []AutocorrPoint{}, MedianDecisionMS: medianSpacing(times)}
	var spacing float64
	if out.MedianDecisionMS != nil {
		spacing = float64(*out.MedianDecisionMS)
	}
	for _, la := range col.Labels {
		accs := lagAccs[la.Label]
		if accs == nil {
			continue
		}
		curve := LagCurve{Label: la.Label, HorizonMS: la.HorizonMS}
		zero := LagPoint{Lag: 0, Sections: baseRank[la.Label].Count}
		if baseIC[la.Label].Count > 0 {
			zero.MeanIC = ptr(baseIC[la.Label].Mean)
		}
		if zero.Sections > 0 {
			zero.MeanRankIC = ptr(baseRank[la.Label].Mean)
			zero.Retention = ptr(1)
		}
		curve.Points = append(curve.Points, zero)
		var lags, rets []float64
		if zero.Retention != nil && *zero.MeanRankIC != 0 {
			lags, rets = append(lags, 0), append(rets, 1)
		}
		for _, lag := range sortedLags(accs) {
			a := accs[lag]
			p := LagPoint{Lag: lag, Sections: a.rank.Count}
			if a.ic.Count > 0 {
				p.MeanIC = ptr(a.ic.Mean)
			}
			if a.rank.Count > 0 {
				p.MeanRankIC = ptr(a.rank.Mean)
			}
			if a.sameBase.Count > 0 && a.sameBase.Mean != 0 {
				p.Retention = ptr(a.sameLag.Mean / a.sameBase.Mean)
				lags, rets = append(lags, float64(lag)), append(rets, *p.Retention)
			}
			curve.Points = append(curve.Points, p)
		}
		curve.HalfLife = fitHalfLife(lags, rets, spacing)
		out.LagCurves = append(out.LagCurves, curve)
	}
	lags, vals := []float64{0}, []float64{1}
	for _, lag := range sortedRunningLags(autocorr) {
		a := autocorr[lag]
		out.Autocorrelation = append(out.Autocorrelation, AutocorrPoint{Lag: lag, Sections: a.Count, Mean: ptr(a.Mean)})
		lags, vals = append(lags, float64(lag)), append(vals, a.Mean)
	}
	if len(autocorr) == 0 {
		lags, vals = nil, nil
	}
	out.AutocorrelationHalfLife = fitHalfLife(lags, vals, spacing)
	return out
}

func ptr(v float64) *float64 { return &v }

func sortedLags(m map[int]*lagAcc) []int {
	keys := make([]int, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	return keys
}

func sortedRunningLags(m map[int]*running) []int {
	keys := make([]int, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	return keys
}

// medianSpacing is the median positive gap between consecutive (ascending) decision times.
func medianSpacing(times []int64) *int64 {
	var gaps []int64
	for i := 1; i < len(times); i++ {
		if d := times[i] - times[i-1]; d > 0 {
			gaps = append(gaps, d)
		}
	}
	if len(gaps) == 0 {
		return nil
	}
	sort.Slice(gaps, func(i, j int) bool { return gaps[i] < gaps[j] })
	mid := gaps[len(gaps)/2]
	if len(gaps)%2 == 0 {
		mid = (gaps[len(gaps)/2-1] + gaps[len(gaps)/2]) / 2
	}
	return &mid
}

// fitHalfLife fits ln|v| = a - rate*lag over the points whose sign equals that of the first (lag 0) point.
// lags are ascending and start at lag 0; spacingMS 0 means unknown.
func fitHalfLife(lags, values []float64, spacingMS float64) HalfLife {
	if len(lags) == 0 || lags[0] != 0 || values[0] == 0 {
		return HalfLife{Reason: "no-baseline"}
	}
	var xs, ys []float64
	for i, v := range values {
		if v != 0 && !math.IsNaN(v) && !math.IsInf(v, 0) && (v > 0) == (values[0] > 0) {
			xs, ys = append(xs, lags[i]), append(ys, math.Log(math.Abs(v)))
		}
	}
	hl := HalfLife{Points: len(xs)}
	if len(xs) < 3 {
		hl.Reason = "too-few-points"
		return hl
	}
	n := float64(len(xs))
	var sx, sy float64
	for i := range xs {
		sx += xs[i]
		sy += ys[i]
	}
	mx, my := sx/n, sy/n
	var sxx, sxy, syy float64
	for i := range xs {
		sxx += (xs[i] - mx) * (xs[i] - mx)
		sxy += (xs[i] - mx) * (ys[i] - my)
		syy += (ys[i] - my) * (ys[i] - my)
	}
	rate := -sxy / sxx
	if sxx == 0 || !(rate > 0) {
		hl.Reason = "no-decay"
		return hl
	}
	hl.Rate = ptr(rate)
	hl.Decisions = ptr(math.Ln2 / rate)
	if spacingMS > 0 {
		hl.MS = ptr(*hl.Decisions * spacingMS)
	}
	if syy > 0 {
		hl.R2 = ptr(sxy * sxy / (sxx * syy))
	} else {
		hl.R2 = ptr(1)
	}
	return hl
}
