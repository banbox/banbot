package risk

import (
	"errors"
	"math"
	"sort"

	"github.com/banbox/banbot/pkg/stats"

	"gonum.org/v1/gonum/mat"
)

type HRPResult struct {
	Weights []float64
	Order   []int
}

// HierarchicalRiskParity implements AFML 16.4/snippets 16.1-16.3: correlation
// distance profiles, Euclidean single linkage, leaf order, recursive bisection.
// Positive marginal variances and PSD covariance are required, but invertibility
// is not. Ties are resolved by stable cluster ids for deterministic artifacts.
func HierarchicalRiskParity(cov [][]float64) (HRPResult, error) {
	n := len(cov)
	if n == 0 {
		return HRPResult{}, errors.New("risk: empty HRP covariance")
	}
	sym, scale, err := hrpSymmetric(cov)
	if err != nil {
		return HRPResult{}, err
	}
	// PSD and risk ratios are invariant to common scale. Normalize by division
	// before eigendecomposition; reciprocal scaling can itself overflow for
	// finite subnormal covariances.
	for i := 0; i < n; i++ {
		for j := 0; j <= i; j++ {
			sym.SetSym(i, j, cov[i][j]/scale)
		}
	}
	if err := hrpCheckPSD(sym); err != nil {
		return HRPResult{}, err
	}
	distance, err := hrpCorrelationDistance(cov)
	if err != nil {
		return HRPResult{}, err
	}
	order := hrpLeafOrder(distance)
	weights := make([]float64, n)
	for i := range weights {
		weights[i] = 1
	}
	if err := hrpBisect(cov, weights, order); err != nil {
		return HRPResult{}, err
	}
	return HRPResult{Weights: weights, Order: order}, nil
}

// hrpSymmetric validates shape, marginal variances and symmetry, returning the
// raw covariance as a SymDense and the largest variance.
func hrpSymmetric(cov [][]float64) (*mat.SymDense, float64, error) {
	n := len(cov)
	for _, row := range cov {
		if len(row) != n {
			return nil, 0, errors.New("risk: HRP covariance must be square")
		}
	}
	sym := mat.NewSymDense(n, nil)
	scale := 0.
	for i := 0; i < n; i++ {
		if !stats.IsFinite(cov[i][i]) || cov[i][i] <= 0 {
			return nil, 0, errors.New("risk: HRP needs positive marginal variances")
		}
		scale = math.Max(scale, cov[i][i])
		for j := 0; j <= i; j++ {
			if !stats.IsFinite(cov[i][j]) || !stats.IsFinite(cov[j][i]) || math.Abs(cov[i][j]-cov[j][i]) > 1e-12*math.Max(1, math.Max(math.Abs(cov[i][j]), math.Abs(cov[j][i]))) {
				return nil, 0, errors.New("risk: HRP covariance is not finite symmetric")
			}
			sym.SetSym(i, j, cov[i][j])
		}
	}
	return sym, scale, nil
}

func hrpCheckPSD(sym *mat.SymDense) error {
	var eig mat.EigenSym
	if !eig.Factorize(sym, false) {
		return errors.New("risk: HRP covariance eigendecomposition failed")
	}
	for _, v := range eig.Values(nil) {
		if !stats.IsFinite(v) || v < -1e-10 {
			return errors.New("risk: HRP covariance is not PSD")
		}
	}
	return nil
}

func hrpCorrelationDistance(cov [][]float64) ([][]float64, error) {
	n := len(cov)
	distance := make([][]float64, n)
	for i := range distance {
		distance[i] = make([]float64, n)
		for j := 0; j < n; j++ {
			rho := cov[i][j] / math.Sqrt(cov[i][i]) / math.Sqrt(cov[j][j])
			if math.Abs(rho) > 1+1e-10 {
				return nil, errors.New("risk: invalid HRP correlation")
			}
			rho = math.Max(-1, math.Min(1, rho))
			distance[i][j] = math.Sqrt((1 - rho) / 2)
		}
	}
	return distance, nil
}

// hrpLeafOrder runs Euclidean single linkage over the distance profiles and
// returns the leaf order of the final cluster.
func hrpLeafOrder(distance [][]float64) []int {
	n := len(distance)
	// scipy.linkage(dist, "single") sees a 2D observation matrix, so the
	// source clusters Euclidean distances of profiles, not condensed D entries.
	dist := make([][]float64, 2*n-1)
	for i := range dist {
		dist[i] = make([]float64, 2*n-1)
	}
	for i := 0; i < n; i++ {
		for j := 0; j < i; j++ {
			sum := 0.
			for k := 0; k < n; k++ {
				delta := distance[i][k] - distance[j][k]
				sum += delta * delta
			}
			dist[i][j] = math.Sqrt(sum)
			dist[j][i] = dist[i][j]
		}
	}
	leaves := make([][]int, 2*n-1)
	active := make([]int, n)
	for i := 0; i < n; i++ {
		leaves[i] = []int{i}
		active[i] = i
	}
	for id := n; id < 2*n-1; id++ {
		a, b := 0, 1
		best := math.Inf(1)
		for i := 0; i < len(active); i++ {
			for j := i + 1; j < len(active); j++ {
				d := dist[active[i]][active[j]]
				if d < best {
					best = d
					a = i
					b = j
				}
			}
		}
		left, right := active[a], active[b]
		leaves[id] = append(append([]int(nil), leaves[left]...), leaves[right]...)
		var next []int
		for _, other := range active {
			if other == left || other == right {
				continue
			}
			dist[id][other] = math.Min(dist[left][other], dist[right][other])
			dist[other][id] = dist[id][other]
			next = append(next, other)
		}
		active = append(next, id)
		sort.Ints(active)
	}
	return append([]int(nil), leaves[2*n-2]...)
}

// hrpBisect applies recursive bisection over items, scaling weights in place.
func hrpBisect(cov [][]float64, weights []float64, items []int) error {
	if len(items) < 2 {
		return nil
	}
	mid := len(items) / 2
	left, right := items[:mid], items[mid:]
	lv, rv := clusterVariance(cov, left), clusterVariance(cov, right)
	if !stats.IsFinite(lv) || !stats.IsFinite(rv) || (lv <= 0 && rv <= 0) {
		return errors.New("risk: HRP cluster risk is degenerate")
	}
	riskScale := math.Max(lv, rv)
	leftRisk, rightRisk := lv/riskScale, rv/riskScale
	alpha := rightRisk / (leftRisk + rightRisk)
	for _, i := range left {
		weights[i] *= alpha
	}
	for _, i := range right {
		weights[i] *= 1 - alpha
	}
	if err := hrpBisect(cov, weights, left); err != nil {
		return err
	}
	return hrpBisect(cov, weights, right)
}

func clusterVariance(cov [][]float64, items []int) float64 {
	inv := make([]float64, len(items))
	total := 0.
	minVariance := math.Inf(1)
	for _, i := range items {
		minVariance = math.Min(minVariance, cov[i][i])
	}
	for k, i := range items {
		inv[k] = minVariance / cov[i][i]
		total += inv[k]
	}
	sum := 0.
	for k, i := range items {
		for l, j := range items {
			sum += (inv[k] / total) * (inv[l] / total) * cov[i][j]
		}
	}
	return math.Max(0, sum)
}
