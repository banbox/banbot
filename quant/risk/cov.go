// Package risk is the single implementation of covariance estimation, dense
// linear algebra helpers and portfolio allocators shared by the factor policy,
// the runner and research code.
package risk

import (
	"errors"
	"math"
)

// CovKind selects the covariance estimator.
type CovKind uint8

const (
	// CovSample is the unbiased sample covariance (Shrinkage ignored).
	CovSample CovKind = iota
	// CovShrunk multiplies every off-diagonal entry by 1-Shrinkage.
	CovShrunk
	// CovDiagonal keeps variances only (Shrinkage reported as 1).
	CovDiagonal
	// CovLedoitWolf shrinks off-diagonals toward the diagonal with the
	// Ledoit-Wolf / Schafer-Strimmer analytic intensity (Shrinkage ignored).
	CovLedoitWolf
)

// CovOptions configures EstimateCovariance.
type CovOptions struct {
	Kind      CovKind
	Shrinkage float64
}

// Covariance is a fitted covariance matrix with the effective shrinkage.
type Covariance struct {
	Matrix    [][]float64
	Samples   int
	Shrinkage float64
}

// EstimateCovariance expects time rows with a stable declared asset order.
// Invalid rows are rejected instead of silently changing the fitted universe.
// Covariance outside float64 range is rejected rather than reporting infinite
// risk or underflowing a nonzero variance to a risk-free asset.
func EstimateCovariance(returns [][]float64, opt CovOptions) (Covariance, error) {
	shrinkage := opt.Shrinkage
	switch opt.Kind {
	case CovSample, CovLedoitWolf:
		shrinkage = 0
	}
	if len(returns) < 2 || len(returns[0]) == 0 || !finiteAll(shrinkage) || shrinkage < 0 || shrinkage > 1 {
		return Covariance{}, errors.New("risk: invalid covariance inputs")
	}
	p := len(returns[0])
	for _, row := range returns {
		if len(row) != p || !finiteAll(row...) {
			return Covariance{}, errors.New("risk: invalid covariance row")
		}
	}
	diagonal := opt.Kind == CovDiagonal
	columns := make([][]float64, p)
	exponents := make([]int, p)
	for j := range columns {
		columns[j] = make([]float64, len(returns))
		for i, row := range returns {
			columns[j][i] = row[j]
		}
		exponents[j] = CenterScaled(columns[j])
	}
	var matrix [][]float64
	var err error
	if opt.Kind == CovLedoitWolf {
		matrix, shrinkage, err = ledoitWolf(columns, exponents)
	} else {
		matrix, err = shrunkMatrix(columns, exponents, shrinkage, diagonal)
	}
	if err != nil {
		return Covariance{}, err
	}
	if diagonal {
		shrinkage = 1
	}
	return Covariance{matrix, len(returns), shrinkage}, nil
}

func shrunkMatrix(columns [][]float64, exponents []int, shrinkage float64, diagonal bool) ([][]float64, error) {
	p, t := len(columns), len(columns[0])
	matrix := make([][]float64, p)
	for i := range matrix {
		matrix[i] = make([]float64, p)
	}
	for i := range matrix {
		for j := 0; j <= i; j++ {
			if i != j && (diagonal || shrinkage == 1) {
				continue
			}
			sum := 0.0
			for k, v := range columns[i] {
				sum += v * columns[j][k]
			}
			value := sum / float64(t-1)
			if i != j {
				value *= 1 - shrinkage
			}
			cov := math.Ldexp(value, exponents[i]+exponents[j])
			if !finiteAll(cov) || (cov == 0 && value != 0) {
				return nil, errors.New("risk: covariance not representable")
			}
			matrix[i][j], matrix[j][i] = cov, cov
		}
	}
	return matrix, nil
}

// ledoitWolf returns the sample covariance shrunk toward its diagonal with
// intensity sum(Var(s_ij)) / sum(s_ij^2) over i != j, clipped to [0,1]
// (Schafer-Strimmer 2005, Ledoit-Wolf 2004 diagonal target). Columns are the
// centered power-of-two scaled series from CenterScaled; intensities are
// computed in a common unit so per-column exponents do not distort them.
func ledoitWolf(columns [][]float64, exponents []int) ([][]float64, float64, error) {
	p, t := len(columns), len(columns[0])
	// Rescale every column to the common (largest) exponent unit.
	base := exponents[0]
	for _, e := range exponents {
		base = max(base, e)
	}
	common := make([][]float64, p)
	for j, col := range columns {
		common[j] = make([]float64, t)
		for k, v := range col {
			common[j][k] = math.Ldexp(v, exponents[j]-base)
		}
	}
	tf := float64(t)
	sumVar, sumSq := 0.0, 0.0
	for i := 0; i < p; i++ {
		for j := 0; j < i; j++ {
			wbar := 0.0
			for k := 0; k < t; k++ {
				wbar += common[i][k] * common[j][k]
			}
			wbar /= tf
			varW := 0.0
			for k := 0; k < t; k++ {
				d := common[i][k]*common[j][k] - wbar
				varW += d * d
			}
			s := tf / (tf - 1) * wbar
			sumVar += tf / math.Pow(tf-1, 3) * varW
			sumSq += s * s
		}
	}
	lambda := 0.0
	if sumSq > 0 {
		lambda = max(0, min(1, sumVar/sumSq))
	} else if sumVar > 0 {
		lambda = 1
	}
	if !finiteAll(lambda) {
		return nil, 0, errors.New("risk: Ledoit-Wolf intensity not finite")
	}
	m, err := shrunkMatrix(columns, exponents, lambda, false)
	return m, lambda, err
}

func finiteAll(values ...float64) bool {
	for _, v := range values {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return false
		}
	}
	return true
}

// CenterScaled replaces finite values with centered values in power-of-two
// units, returning the exponent needed to recover the original units. Scaling
// before subtraction handles opposite-sign extremes and subnormal values;
// centering relative to the first value preserves small differences near a
// large offset. Callers own the nonempty input buffer.
func CenterScaled(values []float64) int {
	scale := 0.0
	for _, v := range values {
		scale = max(scale, math.Abs(v))
	}
	_, exponent := math.Frexp(scale)
	for i, v := range values {
		values[i] = math.Ldexp(v, -exponent)
	}
	anchor := values[0]
	mean := 0.0
	for i, v := range values {
		values[i] = v - anchor
		mean += values[i] / float64(len(values))
	}
	for i := range values {
		values[i] -= mean
	}
	return exponent
}
