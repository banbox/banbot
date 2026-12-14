package chanlab

import (
	"errors"
	"math"

	"gonum.org/v1/gonum/mat"

	"github.com/banbox/banbot/pkg/stats"
	"github.com/banbox/banbot/pkg/stats/risk"
)

type ChanFrontierPoint struct {
	Target, Variance, Sharpe, KKTResidual float64
	Weights                               []float64
}
type ChanFrontierResult struct {
	Points                    []ChanFrontierPoint
	Tangency, MinimumVariance int
}

// ChanLongOnlyFrontier reproduces Box 1.2's 21 inclusive mean-return targets.
// It exhaustively solves feasible active faces, bounded to 12 assets (4095 faces).
// Covariance must be SPD; no ridge, pseudoinverse or target interpolation is used.
// Ties select the first (lowest-target) grid point. MinimumVariance is the GRID
// minimum, distinct from the unconstrained-return minimum-variance endpoint.
func ChanLongOnlyFrontier(mean []float64, cov [][]float64) (ChanFrontierResult, error) {
	n := len(mean)
	if n < 2 || n > 12 || len(cov) != n {
		return ChanFrontierResult{}, errors.New("chan: frontier requires 2..12 assets")
	}
	if _, err := risk.LongOnlyMinVariance(cov, 10000, 1e-10); err != nil {
		return ChanFrontierResult{}, err
	}
	f := chanFrontierSolver{mean: mean, cov: cov, lo: mean[0], hi: mean[0]}
	for i, m := range mean {
		if !stats.IsFinite(m) {
			return ChanFrontierResult{}, errors.New("chan: nonfinite expected return")
		}
		f.lo = math.Min(f.lo, m)
		f.hi = math.Max(f.hi, m)
		f.scale = math.Max(f.scale, cov[i][i])
	}
	result := ChanFrontierResult{}
	for k := 0; k <= 20; k++ {
		target := f.lo + (f.hi-f.lo)*float64(k)/20
		if k == 20 {
			target = f.hi
		}
		best, err := f.bestFace(target, k)
		if err != nil {
			return ChanFrontierResult{}, err
		}
		if best.Weights == nil || !stats.IsFinite(best.Sharpe) {
			return ChanFrontierResult{}, errors.New("chan: frontier infeasible or numerically degenerate face")
		}
		result.Points = append(result.Points, best)
		if k > 0 {
			if best.Sharpe > result.Points[result.Tangency].Sharpe {
				result.Tangency = k
			}
			if best.Variance < result.Points[result.MinimumVariance].Variance {
				result.MinimumVariance = k
			}
		}
	}
	return result, nil
}

// chanFrontierSolver carries the inputs shared by every active-face solve: the return range and the
// covariance scale used to keep the face systems well conditioned.
type chanFrontierSolver struct {
	mean   []float64
	cov    [][]float64
	lo, hi float64
	scale  float64
}

// bestFace scans every active face for grid index k and keeps the lowest-variance feasible KKT point.
func (f *chanFrontierSolver) bestFace(target float64, k int) (ChanFrontierPoint, error) {
	n := len(f.mean)
	best := ChanFrontierPoint{Target: target, Variance: math.Inf(1)}
	// Endpoints permit only assets whose mean equals that endpoint; all-equal
	// means reduce to one equality, avoiding the rank-deficient two-row system.
	endpoint := f.hi == f.lo || k == 0 || k == 20
	for mask := 1; mask < (1 << n); mask++ {
		ids := []int{}
		for i := 0; i < n; i++ {
			if mask&(1<<i) != 0 {
				ids = append(ids, i)
			}
		}
		if endpoint && !f.endpointFaceAllowed(ids, target) {
			continue
		}
		point, ok, err := f.solveFace(ids, target, endpoint)
		if err != nil {
			return ChanFrontierPoint{}, err
		}
		if ok && point.Variance < best.Variance {
			best = point
		}
	}
	return best, nil
}

func (f *chanFrontierSolver) endpointFaceAllowed(ids []int, target float64) bool {
	for _, i := range ids {
		if f.mean[i] != target {
			return false
		}
	}
	return true
}

// solveFace solves the equality-constrained problem on one active face and returns the candidate point;
// ok is false when the face is degenerate or violates feasibility/KKT conditions.
func (f *chanFrontierSolver) solveFace(ids []int, target float64, endpoint bool) (point ChanFrontierPoint, ok bool, err error) {
	n := len(f.mean)
	sub := mat.NewSymDense(len(ids), nil)
	for i, id := range ids {
		for j := 0; j <= i; j++ {
			sub.SetSym(i, j, f.cov[id][ids[j]]/f.scale)
		}
	}
	var ch mat.Cholesky
	if !ch.Factorize(sub) {
		return point, false, errors.New("chan: frontier face factorization failed")
	}
	ones := mat.NewVecDense(len(ids), nil)
	m := mat.NewVecDense(len(ids), nil)
	for i, id := range ids {
		ones.SetVec(i, 1)
		if f.hi != f.lo {
			m.SetVec(i, (f.mean[id]-f.lo)/(f.hi-f.lo))
		}
	}
	var x, y mat.VecDense
	if err := ch.SolveVecTo(&x, ones); err != nil {
		return point, false, err
	}
	a := mat.Dot(ones, &x)
	lambda, eta := 1/a, 0.
	if !endpoint {
		if err := ch.SolveVecTo(&y, m); err != nil {
			return point, false, err
		}
		b, d := mat.Dot(ones, &y), mat.Dot(m, &y)
		det := a*d - b*b
		if det <= 1e-12*a*d {
			return point, false, nil
		}
		t := (target - f.lo) / (f.hi - f.lo)
		lambda = (d - b*t) / det
		eta = (a*t - b) / det
	}
	w := make([]float64, n)
	sum, ret := 0., 0.
	valid := true
	for j, id := range ids {
		v := lambda * x.AtVec(j)
		if !endpoint {
			v += eta * y.AtVec(j)
		}
		if !stats.IsFinite(v) || v < -1e-9 {
			valid = false
			break
		}
		w[id] = math.Max(0, v)
		sum += w[id]
		ret += w[id] * f.mean[id]
	}
	if !valid || math.Abs(sum-1) > 1e-8 || math.Abs(ret-target) > 1e-8*math.Max(1, math.Max(math.Abs(f.lo), math.Abs(f.hi))) {
		return point, false, nil
	}
	variance, residual := f.varianceAndKKT(w, target, endpoint, lambda, eta, sum)
	// Reduced endpoint KKT excludes infeasible off-endpoint directions.
	if residual > 1e-7 {
		return point, false, nil
	}
	variance *= f.scale
	if !stats.IsFinite(variance) || variance <= 0 {
		return point, false, nil
	}
	return ChanFrontierPoint{target, variance, target / math.Sqrt(variance), residual, w}, true, nil
}

// varianceAndKKT returns the scaled portfolio variance and the worst KKT stationarity/complementarity residual.
func (f *chanFrontierSolver) varianceAndKKT(w []float64, target float64, endpoint bool, lambda, eta, sum float64) (variance, residual float64) {
	residual = math.Abs(sum - 1)
	for i := range w {
		g := 0.
		for j := range w {
			g += f.cov[i][j] / f.scale * w[j]
		}
		variance += w[i] * g
		var dual float64
		if endpoint {
			if f.mean[i] != target {
				continue
			}
			dual = lambda
		} else {
			dual = lambda + eta*(f.mean[i]-f.lo)/(f.hi-f.lo)
		}
		if w[i] > 1e-9 {
			residual = math.Max(residual, math.Abs(g-dual))
		} else {
			residual = math.Max(residual, math.Max(0, dual-g))
		}
	}
	return variance, residual
}

// ChanInverseRiskWeights normalizes inverse positive supplied risk. Passing
// volatility reproduces chapter 1 risk parity; passing fixed positive maximum
// drawdowns is an explicit interpretation of Chan's suggestion, not a CPPI rule.
func ChanInverseRiskWeights(risk []float64) ([]float64, error) {
	if len(risk) == 0 {
		return nil, errors.New("chan: empty inverse risk")
	}
	min := math.Inf(1)
	for _, r := range risk {
		if !stats.IsFinite(r) || r <= 0 {
			return nil, errors.New("chan: risks must be finite positive")
		}
		min = math.Min(min, r)
	}
	w := make([]float64, len(risk))
	sum := 0.
	for i, r := range risk {
		w[i] = min / r
		sum += w[i]
	}
	for i := range w {
		w[i] /= sum
	}
	return w, nil
}

// ChanSignedTangency implements Box 1.3 C^-1 m divided by its SIGNED sum.
// The logarithmic Sharpe derivation requires positive expected portfolio return;
// negative or vanishing signed normalizers are rejected rather than presented
// as a maximizing tangency portfolio. Gross exposure may exceed one.
func ChanSignedTangency(mean []float64, cov [][]float64) ([]float64, error) {
	n := len(mean)
	if n == 0 || len(cov) != n {
		return nil, errors.New("chan: tangent dimensions")
	}
	if _, err := risk.LongOnlyMinVariance(cov, 10000, 1e-10); err != nil {
		return nil, err
	}
	scale := 0.
	for i := range mean {
		if !stats.IsFinite(mean[i]) {
			return nil, errors.New("chan: nonfinite mean")
		}
		scale = math.Max(scale, cov[i][i])
	}
	a := mat.NewSymDense(n, nil)
	for i := range mean {
		for j := 0; j <= i; j++ {
			a.SetSym(i, j, cov[i][j]/scale)
		}
	}
	var ch mat.Cholesky
	ch.Factorize(a)
	var x mat.VecDense
	if err := ch.SolveVecTo(&x, mat.NewVecDense(n, mean)); err != nil {
		return nil, err
	}
	sum, gross := 0., 0.
	for i := range mean {
		sum += x.AtVec(i)
		gross += math.Abs(x.AtVec(i))
	}
	if !stats.IsFinite(sum) || sum <= 1e-12*gross || gross == 0 {
		return nil, errors.New("chan: signed tangent normalization nonpositive or degenerate; positive-return derivation unavailable")
	}
	w := make([]float64, n)
	for i := range w {
		w[i] = x.AtVec(i) / sum
		if !stats.IsFinite(w[i]) {
			return nil, errors.New("chan: tangent overflow")
		}
	}
	return w, nil
}
