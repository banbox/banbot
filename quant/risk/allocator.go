package risk

import (
	"errors"
	"sync"

	"github.com/banbox/banbot/internal/registry"
)

// Input is the data an Allocator may use. Cov is the n x n asset covariance in
// a stable asset order; Scores are optional side-aligned expected-return
// signals (same order, used by mean-variance); RiskAversion is the mean-variance
// lambda and must be positive for allocators that use it.
type Input struct {
	Cov          [][]float64
	Scores       []float64
	RiskAversion float64
}

// Allocator maps a covariance matrix to long-only weights. Implementations
// return non-negative weights that sum to one; callers decide how to handle
// errors (the factor policy falls back to inverse-volatility weights).
type Allocator interface {
	Name() string
	Allocate(Input) ([]float64, error)
}

// Allocator names accepted by DefaultAllocators.
const (
	MethodMinVariance  = "min-variance"
	MethodMeanVariance = "mean-variance"
	MethodERC          = "erc"
	MethodRiskParity   = "risk-parity"
	MethodHRP          = "hrp"
)

type allocFunc struct {
	name string
	fn   func(Input) ([]float64, error)
}

func (a allocFunc) Name() string                         { return a.name }
func (a allocFunc) Allocate(in Input) ([]float64, error) { return a.fn(in) }

// NewAllocators builds an independent registry holding the built-in allocators.
func NewAllocators() *registry.Registry[string, Allocator] {
	r := registry.New[string, Allocator]("risk allocators")
	for _, a := range []Allocator{
		allocFunc{MethodMinVariance, allocMinVariance},
		allocFunc{MethodMeanVariance, allocMeanVariance},
		allocFunc{MethodERC, func(in Input) ([]float64, error) { return EqualRiskContribution(in.Cov) }},
		allocFunc{MethodRiskParity, func(in Input) ([]float64, error) { return EqualRiskContribution(in.Cov) }},
		allocFunc{MethodHRP, allocHRP},
	} {
		r.MustRegister(a.Name(), a)
	}
	return r
}

var defaultAllocators = sync.OnceValue(func() *registry.Registry[string, Allocator] {
	r := NewAllocators()
	r.Freeze()
	return r
})

// DefaultAllocators returns the shared frozen registry of built-in allocators.
func DefaultAllocators() *registry.Registry[string, Allocator] { return defaultAllocators() }

// Allocate resolves method in the default registry and runs it.
func Allocate(method string, in Input) ([]float64, error) {
	a, ok := DefaultAllocators().Lookup(method)
	if !ok {
		return nil, errors.New("risk: unknown allocation method " + method)
	}
	return a.Allocate(in)
}

func allocHRP(in Input) ([]float64, error) {
	if len(in.Cov) == 1 {
		return []float64{1}, nil
	}
	res, err := HierarchicalRiskParity(in.Cov)
	if err != nil {
		return nil, err
	}
	return res.Weights, nil
}

// allocMinVariance solves the long-only minimum-variance problem with the
// KKT-verified active set and falls back to simplex-projected gradient descent
// for large or borderline-conditioned matrices.
func allocMinVariance(in Input) ([]float64, error) {
	n := len(in.Cov)
	if n == 1 {
		return []float64{1}, nil
	}
	if n >= 1 && n <= 128 {
		if res, err := LongOnlyMinVariance(in.Cov, 2000, 1e-10); err == nil {
			return res.Weights, nil
		}
	}
	return SimplexMinVariance(in.Cov)
}

func allocMeanVariance(in Input) ([]float64, error) {
	if len(in.Cov) == 1 {
		return []float64{1}, nil
	}
	return meanVarianceWeights(in.Cov, in.Scores, in.RiskAversion)
}

// SimplexMinVariance minimizes w'Cov w on the unit simplex by projected
// gradient descent on the matrix normalized by its largest variance.
func SimplexMinVariance(cov [][]float64) ([]float64, error) {
	n := len(cov)
	if n == 0 {
		return nil, errors.New("risk: empty covariance")
	}
	scale := 0.0
	for i := 0; i < n; i++ {
		if len(cov[i]) != n || !finiteScalar(cov[i][i]) || cov[i][i] <= 0 {
			return nil, errors.New("risk: min-variance requires square positive-diagonal covariance")
		}
		scale = max(scale, cov[i][i])
	}
	norm := make([][]float64, n)
	for i := range norm {
		norm[i] = make([]float64, n)
		for j := range norm[i] {
			norm[i][j] = cov[i][j] / scale
		}
	}
	return simplexMinVariance(norm), nil
}
