package risk

import (
	"errors"
	"math"
	"sort"

	"github.com/banbox/banbot/pkg/stats"
)

// EqualRiskContribution solves for w_i > 0, sum(w) = 1 such that every asset
// contributes equally to portfolio variance: w_i * (Cov * w)_i = w'Cov w / n
// using Spinu's strictly convex cyclical coordinate descent formulation.
func EqualRiskContribution(cov [][]float64) ([]float64, error) {
	n := len(cov)
	if n == 0 {
		return nil, errors.New("risk: empty ERC covariance")
	}
	if n == 1 {
		if len(cov[0]) != 1 || !stats.IsFinite(cov[0][0]) || cov[0][0] <= 0 {
			return nil, errors.New("risk: ERC requires positive variance")
		}
		return []float64{1}, nil
	}
	scale := 0.0
	for i, row := range cov {
		if len(row) != n || !stats.IsFinite(row[i]) || row[i] <= 0 {
			return nil, errors.New("risk: ERC requires square positive-diagonal covariance")
		}
		scale = math.Max(scale, row[i])
	}
	scaled := make([][]float64, n)
	for i := 0; i < n; i++ {
		scaled[i] = make([]float64, n)
		for j := 0; j < n; j++ {
			if !stats.IsFinite(cov[i][j]) || math.Abs(cov[i][j]-cov[j][i]) > 1e-10*math.Max(1, scale) {
				return nil, errors.New("risk: ERC covariance must be finite symmetric")
			}
			scaled[i][j] = cov[i][j] / scale
		}
	}
	budget := 1 / float64(n)
	y := make([]float64, n)
	invVolSum := 0.0
	for i := 0; i < n; i++ {
		y[i] = 1 / math.Sqrt(scaled[i][i])
		invVolSum += y[i]
	}
	for i := range y {
		y[i] /= invVolSum
	}
	sy := make([]float64, n)
	for i := 0; i < n; i++ {
		for j := 0; j < n; j++ {
			sy[i] += scaled[i][j] * y[j]
		}
	}
	for iter := 0; iter < 1000; iter++ {
		maxChange := 0.0
		for i := 0; i < n; i++ {
			diag := scaled[i][i]
			ci := sy[i] - diag*y[i]
			disc := math.Sqrt(ci*ci + 4*diag*budget)
			var next float64
			if ci <= 0 {
				next = (-ci + disc) / (2 * diag)
			} else {
				next = (2 * budget) / (ci + disc)
			}
			delta := next - y[i]
			if delta != 0 {
				maxChange = math.Max(maxChange, math.Abs(delta)/math.Max(next, 1e-12))
				y[i] = next
				for k := 0; k < n; k++ {
					sy[k] += scaled[k][i] * delta
				}
			}
		}
		if maxChange < 1e-13 {
			break
		}
	}
	total := 0.0
	for _, v := range y {
		if !stats.IsFinite(v) || v <= 0 {
			return nil, errors.New("risk: ERC solver failed to converge")
		}
		total += v
	}
	w := make([]float64, n)
	for i, v := range y {
		w[i] = v / total
	}
	return w, nil
}

func simplexMinVariance(normCov [][]float64) []float64 {
	n := len(normCov)
	normBound := 0.0
	for i := 0; i < n; i++ {
		s := 0.0
		for j := 0; j < n; j++ {
			s += math.Abs(normCov[i][j])
		}
		normBound = math.Max(normBound, s)
	}
	step := 1 / math.Max(normBound, 1e-6)
	w := make([]float64, n)
	for i := range w {
		w[i] = 1 / float64(n)
	}
	next := make([]float64, n)
	for iter := 0; iter < 2000; iter++ {
		for i := 0; i < n; i++ {
			g := 0.0
			for j := 0; j < n; j++ {
				g += normCov[i][j] * w[j]
			}
			next[i] = w[i] - step*g
		}
		projectUnitSimplex(next)
		diff := 0.0
		for i := range w {
			diff = math.Max(diff, math.Abs(next[i]-w[i]))
		}
		w, next = next, w
		if diff < 1e-11 {
			break
		}
	}
	return w
}

func projectUnitSimplex(v []float64) {
	n := len(v)
	u := append([]float64(nil), v...)
	sort.Slice(u, func(i, j int) bool { return u[i] > u[j] })
	cssv := 0.0
	rho := -1
	for i := 0; i < n; i++ {
		cssv += u[i]
		t := (cssv - 1) / float64(i+1)
		if u[i]-t > 0 {
			rho = i
		}
	}
	theta := (cssv - 1) / float64(n)
	if rho >= 0 {
		s := 0.0
		for i := 0; i <= rho; i++ {
			s += u[i]
		}
		theta = (s - 1) / float64(rho+1)
	}
	for i := range v {
		v[i] = math.Max(0, v[i]-theta)
	}
}

// PrepareMeanVarianceInputs normalizes covariance to unit average diagonal and
// constructs positive expected excess returns mu = max(0.05*lambda, lambda + 0.5*z)
// from side-aligned factor scores so RiskAversion lambda is scale-invariant across timeframes.
func PrepareMeanVarianceInputs(cov [][]float64, sideScores []float64, riskAversion float64) (tildeCov [][]float64, mu []float64, err error) {
	n := len(cov)
	if n == 0 || len(sideScores) != n {
		return nil, nil, errors.New("risk: invalid mean-variance dimensions")
	}
	meanVar := 0.0
	for i := 0; i < n; i++ {
		if len(cov[i]) != n || !stats.IsFinite(cov[i][i]) || cov[i][i] <= 0 {
			return nil, nil, errors.New("risk: mean-variance requires positive variances")
		}
		meanVar += cov[i][i]
	}
	meanVar /= float64(n)
	tildeCov = make([][]float64, n)
	for i := 0; i < n; i++ {
		tildeCov[i] = make([]float64, n)
		for j := 0; j < n; j++ {
			tildeCov[i][j] = cov[i][j] / meanVar
		}
	}
	meanScore := 0.0
	for _, s := range sideScores {
		meanScore += s
	}
	meanScore /= float64(n)
	varScore := 0.0
	for _, s := range sideScores {
		d := s - meanScore
		varScore += d * d
	}
	stdScore := math.Sqrt(varScore / float64(n))
	mu = make([]float64, n)
	floor := 0.05 * riskAversion
	for i, s := range sideScores {
		z := 0.0
		if stdScore > 1e-12 {
			z = math.Max(-2.0, math.Min(2.0, (s-meanScore)/stdScore))
		}
		mu[i] = math.Max(floor, riskAversion+0.5*z)
	}
	return tildeCov, mu, nil
}

func meanVarianceWeights(cov [][]float64, sideScores []float64, riskAversion float64) ([]float64, error) {
	if len(cov) == 1 {
		return []float64{1}, nil
	}
	tildeCov, mu, err := PrepareMeanVarianceInputs(cov, sideScores, riskAversion)
	if err != nil {
		return nil, err
	}
	n := len(tildeCov)
	normBound := 0.0
	for i := 0; i < n; i++ {
		s := 0.0
		for j := 0; j < n; j++ {
			s += math.Abs(tildeCov[i][j])
		}
		normBound = math.Max(normBound, s)
	}
	step := 1 / math.Max(riskAversion*normBound, 1e-6)
	w := make([]float64, n)
	next := make([]float64, n)
	for iter := 0; iter < 4000; iter++ {
		diff := 0.0
		for i := 0; i < n; i++ {
			risk := 0.0
			for j := 0; j < n; j++ {
				risk += tildeCov[i][j] * w[j]
			}
			v := math.Max(0, w[i]+step*(mu[i]-riskAversion*risk))
			next[i] = v
			diff = math.Max(diff, math.Abs(v-w[i]))
		}
		w, next = next, w
		if diff < 1e-11 {
			break
		}
	}
	sum := 0.0
	for _, v := range w {
		sum += v
	}
	if !stats.IsFinite(sum) || sum <= 0 {
		return nil, errors.New("risk: degenerate mean-variance weights")
	}
	for i := range w {
		w[i] /= sum
	}
	return w, nil
}
