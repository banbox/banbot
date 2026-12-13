package risk

import (
	"math"

	"github.com/banbox/banbot/stats"

	"gonum.org/v1/gonum/mat"
)

// gonumCholeskyMin is the matrix order from which Cholesky delegates to gonum's
// LAPACK-backed factorization; smaller matrices use the allocation-light
// scalar kernel (see BenchmarkCholesky: the scalar kernel wins below ~200).
const gonumCholeskyMin = 256

// pivotFloor is the smallest accepted squared diagonal of the factor after the
// matrix has been divided by its largest diagonal entry.
const pivotFloor = 1e-13

// Cholesky returns the lower factor L of a symmetric positive definite matrix
// (a = L L'), computed on a / max(diag(a)) so ill-scaled inputs are judged by
// relative conditioning. The returned factor is in that normalized unit and
// scale is the divisor, i.e. a = scale * L L'. ok is false for non-square,
// non-finite, non-positive-diagonal or numerically indefinite input.
func Cholesky(a [][]float64) (l [][]float64, scale float64, ok bool) {
	n := len(a)
	if n == 0 {
		return nil, 0, false
	}
	for i := 0; i < n; i++ {
		if len(a[i]) != n || !stats.IsFinite(a[i][i]) || a[i][i] <= 0 {
			return nil, 0, false
		}
		scale = math.Max(scale, a[i][i])
	}
	if n >= gonumCholeskyMin {
		return choleskyGonum(a, scale)
	}
	return choleskyScalar(a, scale)
}

func choleskyScalar(a [][]float64, scale float64) ([][]float64, float64, bool) {
	n := len(a)
	l := make([][]float64, n)
	for i := 0; i < n; i++ {
		l[i] = make([]float64, n)
		for j := 0; j <= i; j++ {
			v := a[i][j] / scale
			for k := 0; k < j; k++ {
				v -= l[i][k] * l[j][k]
			}
			if i == j {
				if v <= pivotFloor {
					return nil, 0, false
				}
				l[i][j] = math.Sqrt(v)
			} else {
				l[i][j] = v / l[j][j]
			}
		}
	}
	return l, scale, true
}

func choleskyGonum(a [][]float64, scale float64) ([][]float64, float64, bool) {
	n := len(a)
	sym := mat.NewSymDense(n, nil)
	for i := 0; i < n; i++ {
		for j := 0; j <= i; j++ {
			v := a[i][j] / scale
			if !stats.IsFinite(v) {
				return nil, 0, false
			}
			sym.SetSym(i, j, v)
		}
	}
	var chol mat.Cholesky
	if !chol.Factorize(sym) {
		return nil, 0, false
	}
	var tri mat.TriDense
	chol.LTo(&tri)
	l := make([][]float64, n)
	for i := 0; i < n; i++ {
		l[i] = make([]float64, n)
		for j := 0; j <= i; j++ {
			l[i][j] = tri.At(i, j)
		}
		if l[i][i]*l[i][i] <= pivotFloor {
			return nil, 0, false
		}
	}
	return l, scale, true
}

// IsPositiveDefinite reports whether Cholesky accepts a.
func IsPositiveDefinite(a [][]float64) bool {
	_, _, ok := Cholesky(a)
	return ok
}

// SolveCholesky solves L L' x = b for the factor returned by Cholesky.
func SolveCholesky(l [][]float64, b []float64) []float64 {
	n := len(l)
	y := make([]float64, n)
	for i := 0; i < n; i++ {
		s := b[i]
		for k := 0; k < i; k++ {
			s -= l[i][k] * y[k]
		}
		y[i] = s / l[i][i]
	}
	x := make([]float64, n)
	for i := n - 1; i >= 0; i-- {
		s := y[i]
		for k := i + 1; k < n; k++ {
			s -= l[k][i] * x[k]
		}
		x[i] = s / l[i][i]
	}
	return x
}

// ShrinkOffDiagonal returns a copy of cov with every off-diagonal entry
// multiplied by 1-delta.
func ShrinkOffDiagonal(cov [][]float64, delta float64) [][]float64 {
	n := len(cov)
	out := make([][]float64, n)
	for i := range cov {
		out[i] = make([]float64, len(cov[i]))
		for j := range cov[i] {
			if i == j {
				out[i][j] = cov[i][j]
			} else {
				out[i][j] = (1 - delta) * cov[i][j]
			}
		}
	}
	return out
}

// SubMatrix extracts rows and columns idx of a.
func SubMatrix(a [][]float64, idx []int) [][]float64 {
	out := make([][]float64, len(idx))
	for i, ii := range idx {
		out[i] = make([]float64, len(idx))
		for j, jj := range idx {
			out[i][j] = a[ii][jj]
		}
	}
	return out
}
