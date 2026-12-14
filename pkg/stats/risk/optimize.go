package risk

import (
	"errors"
	"math"

	"github.com/banbox/banbot/pkg/stats"
)

type Constraints struct {
	Gross, MaxWeight, MaxNet, MaxBeta, VolatilityTarget, TurnoverBudget float64
	LimitNet, LimitBeta, LimitTurnover                                  bool
	LongOnly                                                            bool
	Groups                                                              []string
	GroupCaps                                                           map[string]float64
	Beta                                                                []float64
}
type OptimizeSpec struct {
	ExpectedReturns, Previous []float64
	Covariance                [][]float64
	RiskAversion              float64
	Iterations                int
	Constraints               Constraints
}
type OptimizeResult struct {
	Weights                                            []float64
	Status                                             string
	Iterations                                         int
	Converged                                          bool
	Gross, Net, Beta, Volatility, OneWayTurnover, Cash float64
	Violations                                         map[string]float64
}

// Optimize is a bounded projected-gradient baseline. It never relaxes
// configured limits; infeasible results retain violations and cannot be used
// as ordinary targets. A production solver can replace this native interface.
func Optimize(spec OptimizeSpec) (OptimizeResult, error) {
	n := len(spec.ExpectedReturns)
	c := spec.Constraints
	if err := optimizeCheckInputs(spec, n); err != nil {
		return OptimizeResult{}, err
	}
	normBound, err := optimizeCheckCovariance(spec.Covariance)
	if err != nil {
		return OptimizeResult{}, err
	}
	iterations := spec.Iterations
	if iterations == 0 {
		iterations = 500
	}
	if iterations < 1 || iterations > 10000 {
		return OptimizeResult{}, errors.New("risk: invalid optimizer iteration budget")
	}
	previous := make([]float64, n)
	copy(previous, spec.Previous)
	step := 1 / max(spec.RiskAversion*normBound, 1e-6)
	weights, converged, iterations := optimizeIterate(spec, step, previous, iterations)
	if !stats.AllFinite(weights...) {
		return OptimizeResult{}, errors.New("risk: optimizer numerical overflow")
	}
	r := OptimizeResult{Weights: weights, Status: "feasible", Iterations: iterations, Converged: converged, Violations: map[string]float64{}}
	groups := map[string]float64{}
	for i, w := range weights {
		r.Gross += math.Abs(w)
		r.Net += w
		r.OneWayTurnover += math.Abs(w-previous[i]) / 2
		if c.LimitBeta {
			r.Beta += w * c.Beta[i]
		}
		if len(c.Groups) > 0 {
			groups[c.Groups[i]] += math.Abs(w)
		}
		if c.MaxWeight > 0 && math.Abs(w) > c.MaxWeight+1e-8 {
			r.Violations["single-asset"] = max(r.Violations["single-asset"], math.Abs(w)-c.MaxWeight)
		}
		if c.LongOnly && w < -1e-8 {
			r.Violations["long-only"] = max(r.Violations["long-only"], -w)
		}
	}
	r.Volatility = math.Sqrt(portfolioVariance(spec.Covariance, weights))
	if !stats.AllFinite(r.Volatility, r.Gross, r.Net, r.Beta, r.OneWayTurnover) {
		return OptimizeResult{}, errors.New("risk: optimizer result overflow")
	}
	r.Cash = max(0, 1-r.Gross)
	optimizeMarkViolations(&r, c, groups)
	if len(r.Violations) > 0 {
		r.Status = "infeasible"
	}
	return r, nil
}

func optimizeCheckInputs(spec OptimizeSpec, n int) error {
	c := spec.Constraints
	if n == 0 || len(spec.Covariance) != n || (spec.Previous != nil && len(spec.Previous) != n) || !stats.AllFinite(spec.ExpectedReturns...) || !stats.AllFinite(spec.Previous...) || !stats.AllFinite(spec.RiskAversion, c.Gross, c.MaxWeight, c.MaxNet, c.MaxBeta, c.VolatilityTarget, c.TurnoverBudget) || spec.RiskAversion <= 0 || c.Gross <= 0 || min(c.MaxWeight, c.MaxNet, c.MaxBeta, c.VolatilityTarget, c.TurnoverBudget) < 0 || (len(c.Groups) > 0 && len(c.Groups) != n) || (c.LimitBeta && (len(c.Beta) != n || !stats.AllFinite(c.Beta...))) {
		return errors.New("risk: invalid optimization inputs")
	}
	for _, cap := range c.GroupCaps {
		if !stats.IsFinite(cap) || cap < 0 {
			return errors.New("risk: invalid group cap")
		}
	}
	return nil
}

// optimizeCheckCovariance verifies symmetry and PSD with a tolerant Cholesky
// factorization and returns the max absolute row sum. Zero diagonal assets
// are regularized only numerically and still bounded by hard position caps.
func optimizeCheckCovariance(cov [][]float64) (float64, error) {
	n := len(cov)
	l := make([][]float64, n)
	normBound := 0.0
	for i, row := range cov {
		if len(row) != n || !stats.AllFinite(row...) || row[i] < 0 {
			return 0, errors.New("risk: invalid covariance matrix")
		}
		l[i] = make([]float64, n)
		sum := 0.0
		for j, v := range row {
			sum += math.Abs(v)
			if len(cov[j]) != n || math.Abs(v-cov[j][i]) > 1e-10 {
				return 0, errors.New("risk: asymmetric covariance")
			}
		}
		normBound = max(normBound, sum)
	}
	epsilon := max(1e-14, normBound*1e-12)
	for i := 0; i < n; i++ {
		for j := 0; j <= i; j++ {
			v := cov[i][j]
			for k := 0; k < j; k++ {
				v -= l[i][k] * l[j][k]
			}
			if i == j {
				if v < -epsilon {
					return 0, errors.New("risk: non-PSD covariance")
				}
				l[i][j] = math.Sqrt(max(v, epsilon))
			} else {
				l[i][j] = v / l[j][j]
			}
		}
	}
	return normBound, nil
}

func portfolioVariance(cov [][]float64, w []float64) float64 {
	v := 0.0
	for i := range w {
		for j := range w {
			v += w[i] * cov[i][j] * w[j]
		}
	}
	return max(0, v)
}

// optimizeIterate runs projected gradient ascent and returns the weights, the
// convergence flag and the iteration count actually used.
func optimizeIterate(spec OptimizeSpec, step float64, previous []float64, iterations int) ([]float64, bool, int) {
	n := len(spec.ExpectedReturns)
	c := spec.Constraints
	weights := make([]float64, n)
	converged := false
	for iter := 0; iter < iterations; iter++ {
		next := make([]float64, n)
		for i := range weights {
			risk := 0.0
			for j, w := range weights {
				risk += spec.Covariance[i][j] * w
			}
			next[i] = weights[i] + step*(spec.ExpectedReturns[i]-spec.RiskAversion*risk)
		}
		projectWeights(next, c, spec.Covariance)
		if c.LimitTurnover {
			change := 0.0
			for i := range next {
				change += math.Abs(next[i] - previous[i])
			}
			if change > 2*c.TurnoverBudget {
				ratio := 2 * c.TurnoverBudget / change
				for i := range next {
					next[i] = previous[i] + ratio*(next[i]-previous[i])
				}
			}
		}
		change := 0.0
		for i := range weights {
			change = max(change, math.Abs(next[i]-weights[i]))
		}
		weights = next
		if change < 1e-10 {
			converged = true
			iterations = iter + 1
			break
		}
	}
	return weights, converged, iterations
}

// projectWeights alternates the constraint projections in place for a fixed
// number of passes.
func projectWeights(w []float64, c Constraints, cov [][]float64) {
	for pass := 0; pass < 12; pass++ {
		gross := 0.0
		for i, v := range w {
			if c.LongOnly {
				v = max(0, v)
			}
			if c.MaxWeight > 0 {
				v = max(-c.MaxWeight, min(c.MaxWeight, v))
			}
			w[i] = v
			gross += math.Abs(v)
		}
		if gross > c.Gross {
			for i := range w {
				w[i] *= c.Gross / gross
			}
		}
		projectGroups(w, c)
		if c.LimitNet {
			projectNet(w, c.MaxNet)
		}
		if c.LimitBeta {
			projectBeta(w, c.Beta, c.MaxBeta)
		}
		if c.VolatilityTarget > 0 {
			volatility := math.Sqrt(portfolioVariance(cov, w))
			if volatility > c.VolatilityTarget {
				for i := range w {
					w[i] *= c.VolatilityTarget / volatility
				}
			}
		}
	}
}

func projectGroups(w []float64, c Constraints) {
	if len(c.Groups) == 0 {
		return
	}
	totals := map[string]float64{}
	for i, v := range w {
		totals[c.Groups[i]] += math.Abs(v)
	}
	for i := range w {
		if cap, exists := c.GroupCaps[c.Groups[i]]; exists && totals[c.Groups[i]] > cap {
			w[i] *= cap / totals[c.Groups[i]]
		}
	}
}

func projectNet(w []float64, maxNet float64) {
	net := 0.0
	for _, v := range w {
		net += v
	}
	if math.Abs(net) > maxNet {
		excess := net - math.Copysign(maxNet, net)
		for i := range w {
			w[i] -= excess / float64(len(w))
		}
	}
}

func projectBeta(w, betas []float64, maxBeta float64) {
	beta, denom := 0.0, 0.0
	for i, v := range w {
		beta += v * betas[i]
		denom += betas[i] * betas[i]
	}
	if math.Abs(beta) > maxBeta && denom > 0 {
		excess := beta - math.Copysign(maxBeta, beta)
		for i := range w {
			w[i] -= excess * betas[i] / denom
		}
	}
}

// optimizeMarkViolations records every limit exceeded by the final portfolio.
func optimizeMarkViolations(r *OptimizeResult, c Constraints, groups map[string]float64) {
	check := func(name string, value, limit float64) {
		if value > limit+1e-8 {
			r.Violations[name] = value - limit
		}
	}
	check("gross", r.Gross, c.Gross)
	if c.LimitNet {
		check("net", math.Abs(r.Net), c.MaxNet)
	}
	if c.LimitBeta {
		check("beta", math.Abs(r.Beta), c.MaxBeta)
	}
	if c.VolatilityTarget > 0 {
		check("volatility", r.Volatility, c.VolatilityTarget)
	}
	if c.LimitTurnover {
		check("turnover", r.OneWayTurnover, c.TurnoverBudget)
	}
	for group, cap := range c.GroupCaps {
		check("group:"+group, groups[group], cap)
	}
}
