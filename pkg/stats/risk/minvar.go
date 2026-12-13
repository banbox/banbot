package risk

import (
	"errors"
	"math"

	"github.com/banbox/banbot/pkg/stats"

	"gonum.org/v1/gonum/mat"
)

type MinVarianceResult struct {
	Weights                       []float64
	Variance, Lambda, KKTResidual float64
	Iterations                    int
}

// LongOnlyMinVariance solves min w'Cov w, sum(w)=1, w>=0 by a
// feasible active set. This is the minimum-variance endpoint compared with HRP
// in AFML 16.5, not a CLA efficient-frontier implementation. Covariance must
// be positive definite; no hidden ridge or pseudoinverse changes the objective.
func LongOnlyMinVariance(cov [][]float64, maxIterations int, tolerance float64) (MinVarianceResult, error) {
	n := len(cov)
	if n < 1 || n > 128 || maxIterations < 1 || maxIterations > 10000 || !stats.IsFinite(tolerance) || tolerance < 1e-12 || tolerance > 1e-4 {
		return MinVarianceResult{}, errors.New("risk: invalid minimum-variance budget/tolerance")
	}
	a, scale, err := minVarNormalize(cov, tolerance)
	if err != nil {
		return MinVarianceResult{}, err
	}
	var full mat.Cholesky
	if !full.Factorize(a) {
		return MinVarianceResult{}, errors.New("risk: minimum variance requires positive definite covariance")
	}
	w, free := make([]float64, n), make([]bool, n)
	for i := range w {
		w[i] = 1 / float64(n)
		free[i] = true
	}
	for iteration := 1; iteration <= maxIterations; iteration++ {
		ids, x, denom, err := minVarActiveSolve(a, free)
		if err != nil {
			return MinVarianceResult{}, err
		}
		candidate, alpha, hit := minVarCandidate(n, ids, x, denom, w)
		if hit >= 0 {
			for i := range w {
				w[i] += alpha * (candidate[i] - w[i])
				if math.Abs(w[i]) < 1e-15 {
					w[i] = 0
				}
			}
			w[hit] = 0
			free[hit] = false
			continue
		}
		w = candidate
		gradient := make([]float64, n)
		variance := 0.
		for i := range w {
			for j := range w {
				gradient[i] += a.At(i, j) * w[j]
			}
			variance += w[i] * gradient[i]
		}
		enter := -1
		violation := tolerance
		for i, f := range free {
			if !f && variance-gradient[i] > violation {
				violation = variance - gradient[i]
				enter = i
			}
		}
		if enter >= 0 {
			free[enter] = true
			continue
		}
		residual := minVarKKTResidual(w, gradient, variance, tolerance)
		if residual > tolerance*10 {
			return MinVarianceResult{}, errors.New("risk: minimum variance KKT verification failed")
		}
		return MinVarianceResult{w, variance * scale, variance * scale, residual, iteration}, nil
	}
	return MinVarianceResult{}, errors.New("risk: minimum variance iteration budget exhausted")
}

// minVarNormalize validates the covariance and returns it divided by its
// largest variance together with that scale.
func minVarNormalize(cov [][]float64, tolerance float64) (*mat.SymDense, float64, error) {
	n := len(cov)
	scale := 0.
	for i, row := range cov {
		if len(row) != n || !stats.IsFinite(row[i]) || row[i] <= 0 {
			return nil, 0, errors.New("risk: invalid covariance dimensions/variance")
		}
		scale = math.Max(scale, row[i])
	}
	a := mat.NewSymDense(n, nil)
	for i := range cov {
		for j := 0; j <= i; j++ {
			if !stats.IsFinite(cov[i][j]) || !stats.IsFinite(cov[j][i]) || math.Abs(cov[i][j]-cov[j][i]) > tolerance*scale {
				return nil, 0, errors.New("risk: covariance not finite symmetric")
			}
			a.SetSym(i, j, cov[i][j]/scale)
		}
	}
	return a, scale, nil
}

// minVarActiveSolve solves the equality-constrained system on the free assets.
func minVarActiveSolve(a *mat.SymDense, free []bool) ([]int, *mat.VecDense, float64, error) {
	ids := []int{}
	for i, f := range free {
		if f {
			ids = append(ids, i)
		}
	}
	sub := mat.NewSymDense(len(ids), nil)
	for i, id := range ids {
		for j := 0; j <= i; j++ {
			sub.SetSym(i, j, a.At(id, ids[j]))
		}
	}
	var chol mat.Cholesky
	if !chol.Factorize(sub) {
		return nil, nil, 0, errors.New("risk: active covariance factorization failed")
	}
	ones := mat.NewVecDense(len(ids), nil)
	for i := range ids {
		ones.SetVec(i, 1)
	}
	var x mat.VecDense
	if err := chol.SolveVecTo(&x, ones); err != nil {
		return nil, nil, 0, err
	}
	denom := 0.
	for i := range ids {
		denom += x.AtVec(i)
	}
	if !stats.IsFinite(denom) || denom <= 0 {
		return nil, nil, 0, errors.New("risk: degenerate active solution")
	}
	return ids, &x, denom, nil
}

// minVarCandidate normalizes the active solution and finds the first asset
// that would turn negative along the step from w (hit < 0 when none does).
func minVarCandidate(n int, ids []int, x *mat.VecDense, denom float64, w []float64) (candidate []float64, alpha float64, hit int) {
	candidate = make([]float64, n)
	alpha = 1.
	hit = -1
	for i, id := range ids {
		candidate[id] = x.AtVec(i) / denom
		if candidate[id] < 0 {
			step := w[id] / (w[id] - candidate[id])
			if step < alpha {
				alpha = step
				hit = id
			}
		}
	}
	return candidate, alpha, hit
}

func minVarKKTResidual(w, gradient []float64, variance, tolerance float64) float64 {
	residual, sum := 0., 0.
	for i := range w {
		sum += w[i]
		if w[i] > tolerance {
			residual = math.Max(residual, math.Abs(gradient[i]-variance))
		} else {
			residual = math.Max(residual, math.Max(0, variance-gradient[i]))
		}
		residual = math.Max(residual, math.Max(0, -w[i]))
	}
	return math.Max(residual, math.Abs(sum-1))
}
