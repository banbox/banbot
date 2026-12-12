package factor

import (
	"math"

	ta "github.com/banbox/banta"
	"github.com/banbox/banta/tav"
)

// Rolling-window statistics family: builders and registrations.

func Highest(input *Node, period int) *Node { return periodIndicator("highest", period, input) }
func Lowest(input *Node, period int) *Node  { return periodIndicator("lowest", period, input) }

// TsCorr computes rolling Pearson correlation over complete valid (x, y) pairs.
// Zero variance on either series yields 0.
func TsCorr(x, y *Node, period int) *Node { return periodIndicator("ts-corr", period, x, y) }

// TsCov computes rolling population covariance over complete valid (x, y) pairs.
func TsCov(x, y *Node, period int) *Node { return periodIndicator("ts-cov", period, x, y) }

// TsBeta computes rolling OLS slope Cov(y, x) / Var(x) over complete valid pairs.
// Zero variance on x yields 0.
func TsBeta(y, x *Node, period int) *Node { return periodIndicator("ts-beta", period, y, x) }

// TsSum computes the rolling sum of the last period valid observations.
func TsSum(input *Node, period int) *Node { return periodIndicator("ts-sum", period, input) }

// TsProduct computes the rolling product of the last period valid observations.
func TsProduct(input *Node, period int) *Node { return periodIndicator("ts-product", period, input) }

// TsRank computes the normalized rank in [0, 1] of the latest observation within
// the last period valid observations (average ties; period == 1 yields 0.5).
func TsRank(input *Node, period int) *Node { return periodIndicator("ts-rank", period, input) }

// TsZScore standardizes the latest observation by the rolling mean and population
// standard deviation over period valid observations (zero std yields 0).
func TsZScore(input *Node, period int) *Node { return periodIndicator("ts-zscore", period, input) }

// TsArgMax returns the offset in 0..period-1 from the latest valid observation
// to the window maximum (0 when the latest observation is the maximum).
func TsArgMax(input *Node, period int) *Node { return periodIndicator("ts-argmax", period, input) }

// TsArgMin returns the offset in 0..period-1 from the latest valid observation
// to the window minimum (0 when the latest observation is the minimum).
func TsArgMin(input *Node, period int) *Node { return periodIndicator("ts-argmin", period, input) }

// TsSkew computes rolling unbiased sample skewness (requires period >= 3; zero std yields 0).
func TsSkew(input *Node, period int) *Node { return periodIndicator("ts-skew", period, input) }

// TsKurt computes rolling unbiased sample excess kurtosis (requires period >= 4; zero std yields 0).
func TsKurt(input *Node, period int) *Node { return periodIndicator("ts-kurt", period, input) }

// TsSlope computes the OLS slope against equally spaced time index 0..period-1.
func TsSlope(input *Node, period int) *Node { return periodIndicator("ts-slope", period, input) }

// TsRSquare computes the OLS R-squared in [0, 1] against time index 0..period-1 (zero variance yields 0).
func TsRSquare(input *Node, period int) *Node { return periodIndicator("ts-rsquare", period, input) }

// Hurst computes the rolling rescaled-range (R/S) Hurst exponent in [0, 1] (requires period >= 8).
func Hurst(input *Node, period int) *Node { return periodIndicator("hurst", period, input) }

func init() {
	one := func(name, doc string, minPeriod int, step func([]*ta.Series, int) *ta.Series, batch func([][]float64, int) []float64, build func(*Node, int) *Node) {
		RegisterOp(indicator(OpDef{Name: name, Family: "rolling", Arity: 1, Params: periodParams, MinPeriod: minPeriod, Doc: doc,
			Step: stepOf(step), Batch: batchOf(batch),
			Expr: periodExpr([]string{"ts." + exprName(trimTs(name))}, nil, func(in []*Node, p int) *Node { return build(in[0], p) })}))
	}
	one("highest", "Highest value of the last window valid observations.", 1,
		func(in []*ta.Series, p int) *ta.Series { return ta.Highest(in[0], p) },
		func(in [][]float64, p int) []float64 { return tav.Highest(in[0], p) }, Highest)
	one("lowest", "Lowest value of the last window valid observations.", 1,
		func(in []*ta.Series, p int) *ta.Series { return ta.Lowest(in[0], p) },
		func(in [][]float64, p int) []float64 { return tav.Lowest(in[0], p) }, Lowest)
	one("ts-argmax", "Offset from the latest valid observation to the window maximum.", 1,
		func(in []*ta.Series, p int) *ta.Series { return ta.HighestBar(in[0], p) },
		func(in [][]float64, p int) []float64 { return tav.HighestBar(in[0], p) }, TsArgMax)
	one("ts-argmin", "Offset from the latest valid observation to the window minimum.", 1,
		func(in []*ta.Series, p int) *ta.Series { return ta.LowestBar(in[0], p) },
		func(in [][]float64, p int) []float64 { return tav.LowestBar(in[0], p) }, TsArgMin)
	one("hurst", "Rolling rescaled-range Hurst exponent in [0, 1] (window >= 8).", 8,
		func(in []*ta.Series, p int) *ta.Series { return ta.Hurst(in[0], p) },
		func(in [][]float64, p int) []float64 { return tav.Hurst(in[0], p) }, Hurst)

	// Pure-Go window statistics evaluated over the last window values of the dedicated input series.
	window1 := func(name, doc string, minPeriod int, build func(*Node, int) *Node) {
		RegisterOp(indicator(OpDef{Name: name, Family: "rolling", Arity: 1, Params: periodParams, MinPeriod: minPeriod, Doc: doc,
			Step: func(spec NodeSpec) StepFn {
				p := spec.period()
				return func(in []*ta.Series) float64 {
					if len(in[0].Data) < p {
						return math.NaN()
					}
					return evalRolling1(name, in[0].Data[len(in[0].Data)-p:])
				}
			},
			Batch: batchOf(func(in [][]float64, p int) []float64 { return computeRollingBatch1(name, in[0], p) }),
			Expr:  periodExpr([]string{"ts." + exprName(trimTs(name))}, nil, func(in []*Node, p int) *Node { return build(in[0], p) })}))
	}
	window1("ts-sum", "Rolling sum of the last window valid observations.", 1, TsSum)
	window1("ts-product", "Rolling product of the last window valid observations.", 1, TsProduct)
	window1("ts-rank", "Normalized rank of the latest observation within the window, in [0, 1].", 1, TsRank)
	window1("ts-zscore", "Latest observation standardized by the rolling mean and population deviation.", 1, TsZScore)
	window1("ts-skew", "Rolling unbiased sample skewness (window >= 3).", 3, TsSkew)
	window1("ts-kurt", "Rolling unbiased sample excess kurtosis (window >= 4).", 4, TsKurt)
	window1("ts-slope", "OLS slope against the time index over the window.", 1, TsSlope)
	window1("ts-rsquare", "OLS R-squared against the time index over the window, in [0, 1].", 1, TsRSquare)
	window2 := func(name, doc string, build func(a, b *Node, p int) *Node) {
		RegisterOp(indicator(OpDef{Name: name, Family: "rolling", Arity: 2, Params: periodParams, MinPeriod: 1, Doc: doc,
			Step: func(spec NodeSpec) StepFn {
				p := spec.period()
				return func(in []*ta.Series) float64 {
					if len(in[0].Data) < p || len(in[1].Data) < p {
						return math.NaN()
					}
					return evalRolling2(name, in[0].Data[len(in[0].Data)-p:], in[1].Data[len(in[1].Data)-p:])
				}
			},
			Batch: batchOf(func(in [][]float64, p int) []float64 { return computeRollingBatch2(name, in[0], in[1], p) }),
			Expr:  periodExpr([]string{"ts." + exprName(trimTs(name))}, nil, func(in []*Node, p int) *Node { return build(in[0], in[1], p) })}))
	}
	window2("ts-corr", "Rolling Pearson correlation of two series.", TsCorr)
	window2("ts-cov", "Rolling population covariance of two series.", TsCov)
	window2("ts-beta", "Rolling OLS slope Cov(y, x) / Var(x); arguments are (y, x).", TsBeta)
}

// trimTs maps "ts-sum" to "sum": expression names already carry the "ts." prefix.
func trimTs(name string) string {
	if len(name) > 3 && name[:3] == "ts-" {
		return name[3:]
	}
	return name
}
