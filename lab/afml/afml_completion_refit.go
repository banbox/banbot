package afml

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sort"

	"github.com/banbox/banbot/pkg/stats"
)

type AFMLParameterizedClassifierFit func(parameters map[string]float64, rows [][]float64, labels []int, weights []float64, classes []int) (AFMLProbabilityPredictor, error)
type SearchBaggingConfig struct {
	Estimators                      int
	SampleFraction, FeatureFraction float64
	Seed                            int64
}
type SearchRefitAudit struct{ Rows, Columns []int }

// RefitPurgedSearch completes source9.1's full training-prefix refit, optionally
// bagging the selected pipeline. The callback must fit all transforms anew for
// each bag and use weights. Samples use replacement; feature subsets do not.
// Estimators=0 fits the winner once on all supplied rows/features. Positive bags
// use floor(fraction*size), matching sklearn float max_samples/max_features.
// This training prefix must already be visible/matured; no future holdout is
// accepted implicitly and no OOS performance claim follows from full-data fit.
func RefitPurgedSearch(search PurgedSearchResult, x [][]float64, y, classes []int, weights []float64, bag SearchBaggingConfig, fit AFMLParameterizedClassifierFit) (AFMLProbabilityPredictor, []SearchRefitAudit, error) {
	if fit == nil || search.Best < 0 || search.Best >= len(search.Trials) || len(x) == 0 || len(x) != len(y) || len(x[0]) == 0 || len(classes) < 2 || (weights != nil && len(weights) != len(x)) || bag.Estimators < 0 || bag.Estimators > 10000 {
		return nil, nil, errors.New("afml: invalid search refit inputs")
	}
	k := len(x[0])
	if err := validateRefitData(x, y, classes, weights, k); err != nil {
		return nil, nil, err
	}
	params := search.Trials[search.Best].Parameters
	for key, v := range params {
		if key == "" || !stats.IsFinite(v) {
			return nil, nil, errors.New("afml: invalid winning parameters")
		}
	}
	nrows, ncols, nbags := len(x), k, 1
	if bag.Estimators > 0 {
		if !stats.IsFinite(bag.SampleFraction) || bag.SampleFraction <= 0 || bag.SampleFraction > 1 || !stats.IsFinite(bag.FeatureFraction) || bag.FeatureFraction <= 0 || bag.FeatureFraction > 1 {
			return nil, nil, errors.New("afml: invalid refit bag fractions")
		}
		nbags = bag.Estimators
		nrows = int(bag.SampleFraction * float64(len(x)))
		ncols = max(1, int(bag.FeatureFraction*float64(k)))
		if nrows == 0 {
			return nil, nil, errors.New("afml: empty refit bootstrap")
		}
	}
	if float64(nbags)*float64(nrows)*float64(ncols) > 1e8 {
		return nil, nil, errors.New("afml: refit work budget exceeded")
	}
	rng := rand.New(rand.NewSource(bag.Seed))
	audit := make([]SearchRefitAudit, nbags)
	predictors := make([]AFMLProbabilityPredictor, nbags)
	for b := range nbags {
		rows, cols := drawRefitBag(rng, len(x), k, nrows, ncols, bag.Estimators > 0)
		audit[b] = SearchRefitAudit{append([]int(nil), rows...), append([]int(nil), cols...)}
		predictor, err := fitRefitBag(b, x, y, weights, classes, rows, cols, params, fit)
		if err != nil {
			return nil, nil, err
		}
		predictors[b] = predictor
	}
	// Capture private copies: returned audit is writable without changing routing.
	columns := make([][]int, nbags)
	for b := range audit {
		columns[b] = append([]int(nil), audit[b].Columns...)
	}
	return newRefitEnsemble(predictors, columns, k, len(classes)), audit, nil
}

// validateRefitData checks class uniqueness, rectangular finite features,
// known labels and non-negative finite weights with positive total mass.
func validateRefitData(x [][]float64, y, classes []int, weights []float64, k int) error {
	seen := map[int]bool{}
	for _, c := range classes {
		if seen[c] {
			return errors.New("afml: duplicate refit class")
		}
		seen[c] = true
	}
	mass := 0.
	for i, row := range x {
		if len(row) != k || !seen[y[i]] {
			return errors.New("afml: inconsistent refit rows/labels")
		}
		for _, v := range row {
			if !stats.IsFinite(v) {
				return errors.New("afml: nonfinite refit features")
			}
		}
		w := 1.
		if weights != nil {
			w = weights[i]
		}
		if !stats.IsFinite(w) || w < 0 {
			return errors.New("afml: invalid refit weight")
		}
		mass += w
	}
	if mass <= 0 || !stats.IsFinite(mass) {
		return errors.New("afml: invalid refit total weight")
	}
	return nil
}

// drawRefitBag selects bag rows (with replacement) and sorted feature columns
// (without); without bagging it returns the identity selection.
func drawRefitBag(rng *rand.Rand, nx, k, nrows, ncols int, bagged bool) ([]int, []int) {
	rows, cols := make([]int, nrows), make([]int, ncols)
	for i := range rows {
		rows[i] = i
		if bagged {
			rows[i] = rng.Intn(nx)
		}
	}
	for j := range cols {
		cols[j] = j
	}
	if bagged {
		copy(cols, rng.Perm(k)[:ncols])
		sort.Ints(cols)
	}
	return rows, cols
}

// fitRefitBag materializes bag b's sub-matrix and fits one predictor on it.
func fitRefitBag(b int, x [][]float64, y []int, weights []float64, classes, rows, cols []int, params map[string]float64, fit AFMLParameterizedClassifierFit) (AFMLProbabilityPredictor, error) {
	nrows, ncols := len(rows), len(cols)
	xx := make([][]float64, nrows)
	yy := make([]int, nrows)
	ww := make([]float64, nrows)
	sampleMass := 0.
	for i, row := range rows {
		xx[i] = make([]float64, ncols)
		for j, col := range cols {
			xx[i][j] = x[row][col]
		}
		yy[i] = y[row]
		ww[i] = 1
		if weights != nil {
			ww[i] = weights[row]
		}
		sampleMass += ww[i]
	}
	if sampleMass == 0 || !stats.IsFinite(sampleMass) {
		return nil, errors.New("afml: refit bootstrap has invalid total weight")
	}
	owned := map[string]float64{}
	for key, v := range params {
		owned[key] = v
	}
	predictor, err := fit(owned, xx, yy, ww, append([]int(nil), classes...))
	if err != nil {
		return nil, fmt.Errorf("afml: refit bag%d: %w", b, err)
	}
	if predictor == nil {
		return nil, errors.New("afml: nil refit predictor")
	}
	return predictor, nil
}

// newRefitEnsemble averages the bag predictors, each routed to its columns.
func newRefitEnsemble(predictors []AFMLProbabilityPredictor, columns [][]int, k, classCount int) AFMLProbabilityPredictor {
	nbags := len(predictors)
	return func(rows [][]float64) ([][]float64, error) {
		out := make([][]float64, len(rows))
		for i, row := range rows {
			if len(row) != k {
				return nil, errors.New("afml: refit prediction dimensions")
			}
			for _, v := range row {
				if !stats.IsFinite(v) {
					return nil, errors.New("afml: refit prediction nonfinite")
				}
			}
			out[i] = make([]float64, classCount)
		}
		for b, predictor := range predictors {
			xx := make([][]float64, len(rows))
			for i, row := range rows {
				xx[i] = make([]float64, len(columns[b]))
				for j, col := range columns[b] {
					xx[i][j] = row[col]
				}
			}
			p, err := predictor(xx)
			if err != nil {
				return nil, err
			}
			if err := accumulateRefitProbabilities(out, p, classCount, nbags); err != nil {
				return nil, err
			}
		}
		return out, nil
	}
}

// accumulateRefitProbabilities validates one bag's probabilities and adds their
// 1/nbags share into out.
func accumulateRefitProbabilities(out, p [][]float64, classCount, nbags int) error {
	if len(p) != len(out) {
		return errors.New("afml: refit predictor row mismatch")
	}
	for i, pr := range p {
		if len(pr) != classCount {
			return errors.New("afml: refit predictor class mismatch")
		}
		sum := 0.
		for j, v := range pr {
			if !stats.IsFinite(v) || v < 0 || v > 1 {
				return errors.New("afml: invalid refit probabilities")
			}
			sum += v
			out[i][j] += v / float64(nbags)
		}
		if math.Abs(sum-1) > 1e-10 {
			return errors.New("afml: refit probabilities not normalized")
		}
	}
	return nil
}
