package fportfolio

import (
	"errors"
	"math"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/pkg/stats"
	"github.com/banbox/banbot/pkg/stats/risk"
)

// PopulateContextRiskFromFrame extracts valid positive "volatility" (or cfg.VolatilityColumn)
// and finite "beta" (or cfg.BetaColumn) outputs from c.Frame.Values without overwriting any
// explicit per-SID values already injected on c.Volatility or c.Beta.
func PopulateContextRiskFromFrame(c *PortfolioContext, cfg AllocationConfig) (volFromFrame, betaFromFrame bool) {
	volCol := cfg.VolatilityColumn
	if volCol == "" {
		volCol = VolatilityOutput
	}
	if col, ok := c.Frame.Values[volCol]; ok {
		volFromFrame = true
		if c.Volatility == nil {
			c.Volatility = make(map[int32]float64, len(col))
		}
		for sid, n := range col {
			if _, exists := c.Volatility[sid]; !exists && n.Validity == fcore.Valid && n.Value > 0 && stats.IsFinite(n.Value) {
				c.Volatility[sid] = n.Value
			}
		}
	}
	betaCol := cfg.BetaColumn
	if betaCol == "" {
		betaCol = BetaOutput
	}
	if col, ok := c.Frame.Values[betaCol]; ok {
		betaFromFrame = true
		if c.Beta == nil {
			c.Beta = make(map[int32]float64, len(col))
		}
		for sid, n := range col {
			if _, exists := c.Beta[sid]; !exists && n.Validity == fcore.Valid && stats.IsFinite(n.Value) {
				c.Beta[sid] = n.Value
			}
		}
	}
	return volFromFrame, betaFromFrame
}

func allocateSideCovariance(chosen []int32, sign float64, method string, cfg AllocationConfig, ctx PortfolioContext, scores map[int32]float64) ([]float64, error) {
	n := len(chosen)
	if n == 1 {
		return []float64{1}, nil
	}
	cov, ready, err := resolveSideCovariance(chosen, cfg, ctx)
	if err != nil {
		return nil, err
	}
	if !ready {
		return fallbackRiskWeights(chosen, ctx.Volatility), nil
	}
	sideScores := make([]float64, n)
	for i, sid := range chosen {
		sideScores[i] = sign * scores[sid]
	}
	optimizer := ctx.RiskOptimizer
	if optimizer == nil {
		optimizer = defaultSideRiskOptimizer
	}
	weights, optErr := optimizer(method, cov, sideScores, cfg)
	if optErr != nil || len(weights) != n {
		return fallbackRiskWeights(chosen, ctx.Volatility), nil
	}
	sum := 0.0
	for _, w := range weights {
		if !stats.IsFinite(w) || w < -1e-9 {
			return fallbackRiskWeights(chosen, ctx.Volatility), nil
		}
		if w > 0 {
			sum += w
		}
	}
	if sum <= 0 {
		return fallbackRiskWeights(chosen, ctx.Volatility), nil
	}
	normalized := make([]float64, n)
	for i, w := range weights {
		if w > 0 {
			normalized[i] = w / sum
		}
	}
	return normalized, nil
}

func fallbackRiskWeights(chosen []int32, vol map[int32]float64) []float64 {
	n := len(chosen)
	weights := make([]float64, n)
	invSum := 0.0
	allPos := len(vol) > 0
	if allPos {
		for i, sid := range chosen {
			sigma := vol[sid]
			if sigma <= 0 || !stats.IsFinite(sigma) {
				allPos = false
				break
			}
			weights[i] = 1 / sigma
			invSum += weights[i]
		}
	}
	if allPos && invSum > 0 {
		for i := range weights {
			weights[i] /= invSum
		}
		return weights
	}
	eq := 1 / float64(n)
	for i := range weights {
		weights[i] = eq
	}
	return weights
}

func resolveSideCovariance(chosen []int32, cfg AllocationConfig, ctx PortfolioContext) ([][]float64, bool, error) {
	n := len(chosen)
	if ctx.Covariance != nil {
		idx := make(map[int32]int, len(ctx.Covariance.SIDs))
		for i, sid := range ctx.Covariance.SIDs {
			idx[sid] = i
		}
		if len(ctx.Covariance.Matrix) != len(ctx.Covariance.SIDs) {
			return nil, false, errors.New("factor: invalid covariance matrix dimensions")
		}
		sub := make([][]float64, n)
		for i, sidI := range chosen {
			ri, ok := idx[sidI]
			if !ok || len(ctx.Covariance.Matrix[ri]) != len(ctx.Covariance.SIDs) {
				return nil, false, nil
			}
			sub[i] = make([]float64, n)
			for j, sidJ := range chosen {
				rj, ok := idx[sidJ]
				if !ok {
					return nil, false, nil
				}
				v := ctx.Covariance.Matrix[ri][rj]
				if !stats.IsFinite(v) {
					return nil, false, errors.New("factor: non-finite covariance entry")
				}
				if i != j && cfg.Shrinkage > 0 {
					v *= 1 - cfg.Shrinkage
				}
				sub[i][j] = v
			}
			if sub[i][i] <= 1e-24 {
				return nil, false, nil
			}
		}
		for i := 0; i < n; i++ {
			for j := 0; j < i; j++ {
				if math.Abs(sub[i][j]-sub[j][i]) > 1e-10*math.Max(1, math.Max(math.Abs(sub[i][j]), math.Abs(sub[j][i]))) {
					return nil, false, errors.New("factor: asymmetric covariance matrix")
				}
			}
		}
		if !risk.IsPositiveDefinite(sub) {
			sub = risk.ShrinkOffDiagonal(sub, 0.05)
			if !risk.IsPositiveDefinite(sub) {
				return nil, false, nil
			}
		}
		return sub, true, nil
	}
	window := cfg.EffectiveRiskWindow()
	if len(ctx.ReturnHistory) < window {
		return nil, false, nil
	}
	var aligned [][]float64
	for k := len(ctx.ReturnHistory) - 1; k >= 0 && len(aligned) < window; k-- {
		rowMap := ctx.ReturnHistory[k].Returns
		row := make([]float64, n)
		complete := true
		for j, sid := range chosen {
			v, ok := rowMap[sid]
			if !ok || !stats.IsFinite(v) {
				complete = false
				break
			}
			row[j] = v
		}
		if complete {
			aligned = append(aligned, row)
		}
	}
	if len(aligned) < window {
		return nil, false, nil
	}
	for l, r := 0, len(aligned)-1; l < r; l, r = l+1, r-1 {
		aligned[l], aligned[r] = aligned[r], aligned[l]
	}
	cov, ok := sampleCovarianceShrunk(aligned, cfg.Shrinkage)
	if !ok {
		return nil, false, nil
	}
	if !risk.IsPositiveDefinite(cov) {
		cov = risk.ShrinkOffDiagonal(cov, math.Max(cfg.Shrinkage, 0.05))
		if !risk.IsPositiveDefinite(cov) {
			return nil, false, nil
		}
	}
	return cov, true, nil
}

func sampleCovarianceShrunk(returns [][]float64, shrinkage float64) ([][]float64, bool) {
	kind := risk.CovShrunk
	est, err := risk.EstimateCovariance(returns, risk.CovOptions{Kind: kind, Shrinkage: shrinkage})
	if err != nil {
		return nil, false
	}
	for i := range est.Matrix {
		if est.Matrix[i][i] <= 1e-24 {
			return nil, false
		}
	}
	return est.Matrix, true
}

func defaultSideRiskOptimizer(method string, cov [][]float64, sideScores []float64, cfg AllocationConfig) ([]float64, error) {
	return risk.Allocate(method, risk.Input{Cov: cov, Scores: sideScores, RiskAversion: cfg.EffectiveRiskAversion()})
}
