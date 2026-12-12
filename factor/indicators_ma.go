package factor

import (
	"math"

	ta "github.com/banbox/banta"
	"github.com/banbox/banta/tav"
)

// Moving-average family: builders and registrations.

// SMA computes the arithmetic mean of the last period valid observations.
func SMA(input *Node, period int) *Node { return periodIndicator("sma", period, input) }

// RMA uses Wilder smoothing, seeded with a period-observation arithmetic mean.
func RMA(input *Node, period int) *Node { return periodIndicator("rma", period, input) }

// WMA weights the oldest observation by 1 and the newest by period.
func WMA(input *Node, period int) *Node { return periodIndicator("wma", period, input) }

// DecayLinear is a semantic alias for WMA (linearly decaying weights 1..period).
func DecayLinear(input *Node, period int) *Node { return WMA(input, period) }

// DEMA computes the double exponential moving average 2*EMA(x, period) - EMA(EMA(x, period), period).
func DEMA(input *Node, period int) *Node { return periodIndicator("dema", period, input) }

// TEMA computes the triple exponential moving average 3*EMA1 - 3*EMA2 + EMA3.
func TEMA(input *Node, period int) *Node { return periodIndicator("tema", period, input) }

// HMA computes Hull Moving Average WMA(2*WMA(x, period/2) - WMA(x, period), floor(sqrt(period))) (requires period >= 2).
func HMA(input *Node, period int) *Node { return periodIndicator("hma", period, input) }

// KAMA computes Kaufman's Adaptive Moving Average with standard fast=2, slow=30 smoothing constants.
func KAMA(input *Node, period int) *Node { return periodIndicator("kama", period, input) }

// KAMABy computes Kaufman's Adaptive Moving Average with explicit period, fast, and slow smoothing lengths (fast < slow).
func KAMABy(input *Node, period, fast, slow int) *Node {
	n := periodIndicator("kama-by", period, input)
	n.Spec.Parameters["fast"] = float64(fast)
	n.Spec.Parameters["slow"] = float64(slow)
	return n
}

// ALMA computes Arnaud Legoux Moving Average with Gaussian center offset in [0, 1] and sigma > 0.
func ALMA(input *Node, period int, offset, sigma float64) *Node {
	n := periodIndicator("alma", period, input)
	n.Spec.Parameters["offset"] = offset
	n.Spec.Parameters["sigma"] = sigma
	return n
}

// TRIMA computes the triangular moving average SMA(SMA(x, ceil(period/2)), floor(period/2)+1).
func TRIMA(input *Node, period int) *Node { return periodIndicator("trima", period, input) }

// ER computes Kaufman's Efficiency Ratio |x[t] - x[t-period]| / sum(|x[i] - x[i-1]|, period).
func ER(input *Node, period int) *Node { return periodIndicator("er", period, input) }

// Kalman1D computes a 1D random-walk Kalman filter state estimate (processNoise > 0, measNoise > 0).
func Kalman1D(input *Node, processNoise, measNoise float64) *Node {
	n := technicalNode("kalman1d", input)
	n.Spec.Parameters["process_noise"] = processNoise
	n.Spec.Parameters["meas_noise"] = measNoise
	return n
}

func init() {
	one := func(name, doc string, minPeriod int, step func([]*ta.Series, int) *ta.Series, batch func([][]float64, int) []float64, expr *ExprDef, lookback func(NodeSpec) (int, int)) {
		RegisterOp(indicator(OpDef{Name: name, Family: "ma", Arity: 1, Params: periodParams, MinPeriod: minPeriod, Doc: doc,
			Lookback: lookback, Step: stepOf(step), Batch: batchOf(batch), Expr: expr}))
	}
	d1 := func(name string, build func(*Node, int) *Node, aliases ...string) *ExprDef {
		return periodExpr(append([]string{"ts." + name}, aliases...), nil, func(in []*Node, p int) *Node { return build(in[0], p) })
	}
	one("sma", "Arithmetic mean of the last window valid observations.", 1,
		func(in []*ta.Series, p int) *ta.Series { return ta.SMA(in[0], p) },
		func(in [][]float64, p int) []float64 { return tav.SMA(in[0], p) }, d1("sma", SMA), nil)
	one("rma", "Wilder smoothing seeded with a window-observation mean.", 1,
		func(in []*ta.Series, p int) *ta.Series { return ta.RMA(in[0], p) },
		func(in [][]float64, p int) []float64 { return tav.RMA(in[0], p) }, d1("rma", RMA), nil)
	one("wma", "Linearly weighted mean (newest weight = window); alias decay_linear.", 1,
		func(in []*ta.Series, p int) *ta.Series { return ta.WMA(in[0], p) },
		func(in [][]float64, p int) []float64 { return tav.WMA(in[0], p) }, d1("wma", WMA, "ts.decay_linear"), nil)
	one("dema", "Double exponential moving average.", 1,
		func(in []*ta.Series, p int) *ta.Series { return ta.DEMA(in[0], p) },
		func(in [][]float64, p int) []float64 { return tav.DEMA(in[0], p) }, d1("dema", DEMA),
		func(spec NodeSpec) (int, int) { w := 2 * (spec.period() - 1); return w, w + 1 })
	RegisterOp(indicator(OpDef{Name: "tema", Family: "ma", Arity: 1, Params: periodParams, MinPeriod: 1, Doc: "Triple exponential moving average.",
		Lookback: func(spec NodeSpec) (int, int) { w := 3 * (spec.period() - 1); return w, w + 1 },
		Step:     stepOf(func(in []*ta.Series, p int) *ta.Series { return ta.TEMA(in[0], p) }),
		Batch: batchOf(func(in [][]float64, p int) []float64 {
			e1 := tav.EMA(in[0], p)
			e2 := tav.EMA(e1, p)
			e3 := tav.EMA(e2, p)
			out := make([]float64, len(in[0]))
			for i := range out {
				out[i] = 3*e1[i] - 3*e2[i] + e3[i]
			}
			return out
		}),
		Expr: d1("tema", TEMA)}))
	one("hma", "Hull moving average (window >= 2).", 2,
		func(in []*ta.Series, p int) *ta.Series { return ta.HMA(in[0], p) },
		func(in [][]float64, p int) []float64 { return tav.HMA(in[0], p) }, d1("hma", HMA),
		func(spec NodeSpec) (int, int) {
			p := spec.period()
			w := p + int(math.Floor(math.Sqrt(float64(p)))) - 2
			return w, w + 1
		})
	// ts.kama(x, window) uses fast=2/slow=30; ts.kama(x, window, fast, slow) selects kama-by.
	one("kama", "Kaufman adaptive moving average (fast=2, slow=30); with fast/slow arguments it is kama-by.", 1,
		func(in []*ta.Series, p int) *ta.Series { return ta.KAMA(in[0], p) },
		func(in [][]float64, p int) []float64 { return tav.KAMA(in[0], p) },
		&ExprDef{Names: []string{"ts.kama"}, Signature: "ts.kama(x, window[, fast, slow])", Params: func(argc int) []ParamDef {
			if argc == 4 {
				return intParams("period", "fast", "slow")
			}
			return periodParams
		}, Build: func(in []*Node, p []float64) (*Node, error) {
			if len(p) == 3 {
				if p[1] >= p[2] {
					return nil, &ExprError{Arg: -1, Msg: "KAMA requires fast < slow"}
				}
				return KAMABy(in[0], int(p[0]), int(p[1]), int(p[2])), nil
			}
			return KAMA(in[0], int(p[0])), nil
		}}, lookbackPeriod)
	RegisterOp(indicator(OpDef{Name: "kama-by", Family: "ma", Arity: 1, Params: intParams("period", "fast", "slow"), MinPeriod: 1, Doc: "Kaufman adaptive moving average with explicit fast and slow lengths.",
		Lookback: lookbackPeriod,
		Step: func(spec NodeSpec) StepFn {
			p, f, s := spec.period(), int(spec.Parameters["fast"]), int(spec.Parameters["slow"])
			return func(in []*ta.Series) float64 { return ta.KAMABy(in[0], p, f, s).Get(0) }
		},
		Batch: func(spec NodeSpec) BatchFn {
			p, f, s := spec.period(), int(spec.Parameters["fast"]), int(spec.Parameters["slow"])
			return func(in [][]float64) []float64 { return tav.KAMABy(in[0], p, f, s) }
		}}))
	RegisterOp(indicator(OpDef{Name: "alma", Family: "ma", Arity: 1, MinPeriod: 1, Doc: "Arnaud Legoux moving average (offset in [0,1], sigma > 0; defaults 0.85 and 6).",
		Params: []ParamDef{param("period", ParamPeriod), param("offset", ParamUnitInterval), param("sigma", ParamPositive)},
		Step: func(spec NodeSpec) StepFn {
			p, sigma, offset := spec.period(), spec.Parameters["sigma"], spec.Parameters["offset"]
			return func(in []*ta.Series) float64 { return ta.ALMA(in[0], p, sigma, offset).Get(0) }
		},
		Batch: func(spec NodeSpec) BatchFn {
			p, sigma, offset := spec.period(), spec.Parameters["sigma"], spec.Parameters["offset"]
			return func(in [][]float64) []float64 { return tav.ALMA(in[0], p, sigma, offset) }
		},
		Expr: &ExprDef{Names: []string{"ts.alma"}, Signature: "ts.alma(x, window[, offset, sigma])", Params: func(argc int) []ParamDef {
			if argc != 2 {
				return []ParamDef{param("period", ParamPeriod), param("offset", ParamUnitInterval), param("sigma", ParamPositive)}
			}
			return periodParams
		}, Build: func(in []*Node, p []float64) (*Node, error) {
			if len(p) == 1 {
				return ALMA(in[0], int(p[0]), 0.85, 6.0), nil
			}
			return ALMA(in[0], int(p[0]), p[1], p[2]), nil
		}}}))
	one("trima", "Triangular moving average.", 1,
		func(in []*ta.Series, p int) *ta.Series { return ta.TRIMA(in[0], p) },
		func(in [][]float64, p int) []float64 { return tav.TRIMA(in[0], p) }, d1("trima", TRIMA), nil)
	one("er", "Kaufman efficiency ratio.", 1,
		func(in []*ta.Series, p int) *ta.Series { return ta.ER(in[0], p) },
		func(in [][]float64, p int) []float64 { return tav.ER(in[0], p) }, d1("er", ER), lookbackPeriod)
	RegisterOp(indicator(OpDef{Name: "kalman1d", Family: "ma", Arity: 1, Params: []ParamDef{param("process_noise", ParamPositive), param("meas_noise", ParamPositive)},
		Doc:      "One-dimensional random-walk Kalman filter estimate (process and measurement noise > 0).",
		Lookback: lookbackFixed(0, 2),
		Step: func(spec NodeSpec) StepFn {
			q, r := spec.Parameters["process_noise"], spec.Parameters["meas_noise"]
			return func(in []*ta.Series) float64 { return ta.Kalman1D(in[0], q, r).Get(0) }
		},
		Batch: func(spec NodeSpec) BatchFn {
			q, r := spec.Parameters["process_noise"], spec.Parameters["meas_noise"]
			return func(in [][]float64) []float64 { return tav.Kalman1D(in[0], q, r) }
		},
		Expr: &ExprDef{Names: []string{"ts.kalman1d"}, Params: func(int) []ParamDef {
			return []ParamDef{param("process_noise", ParamPositive), param("meas_noise", ParamPositive)}
		}, Build: func(in []*Node, p []float64) (*Node, error) { return Kalman1D(in[0], p[0], p[1]), nil }}}))
}
