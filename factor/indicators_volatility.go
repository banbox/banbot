package factor

import (
	ta "github.com/banbox/banta"
	"github.com/banbox/banta/tav"
)

// Volatility and channel family: builders and registrations.

// TR requires a previous valid close, so its first observation is warmup.
func TR(high, low, close *Node) *Node { return technicalNode("tr", high, low, close) }

// ATR smooths true range with Wilder's period-observation RMA.
func ATR(high, low, close *Node, period int) *Node {
	return periodIndicator("atr", period, high, low, close)
}

// NATR computes Normalized Average True Range 100 * ATR(period) / close.
func NATR(high, low, close *Node, period int) *Node {
	return periodIndicator("natr", period, high, low, close)
}

// BBands returns SMA plus stdUp population standard deviations, SMA, and SMA
// minus stdDown deviations. Deviation multipliers must be finite and >= 0.
func BBands(input *Node, period int, stdUp, stdDown float64) (upper, middle, lower *Node) {
	makeNode := func(operator string) *Node {
		n := periodIndicator(operator, period, input)
		n.Spec.Parameters["std_up"], n.Spec.Parameters["std_down"] = stdUp, stdDown
		return n
	}
	return makeNode("bbands-upper"), makeNode("bbands-middle"), makeNode("bbands-lower")
}

// DonchianUpper computes the rolling period-bar high channel upper bound.
func DonchianUpper(high, low *Node, period int) *Node {
	return periodIndicator("donchian-upper", period, high, low)
}

// DonchianMid computes the midpoint (DonchianUpper + DonchianLower) / 2.
func DonchianMid(high, low *Node, period int) *Node {
	return periodIndicator("donchian-mid", period, high, low)
}

// DonchianLower computes the rolling period-bar low channel lower bound.
func DonchianLower(high, low *Node, period int) *Node {
	return periodIndicator("donchian-lower", period, high, low)
}

// Donchian returns upper, mid, and lower Donchian channel nodes.
func Donchian(high, low *Node, period int) (upper, middle, lower *Node) {
	return DonchianUpper(high, low, period), DonchianMid(high, low, period), DonchianLower(high, low, period)
}

func keltnerBand(operator string, high, low, close *Node, period int, multiplier float64) *Node {
	n := periodIndicator(operator, period, high, low, close)
	n.Spec.Parameters["mult"] = multiplier
	return n
}

// KeltnerUpper computes EMA(close, period) + multiplier * ATR(high, low, close, period) (multiplier >= 0).
func KeltnerUpper(high, low, close *Node, period int, multiplier float64) *Node {
	return keltnerBand("keltner-upper", high, low, close, period, multiplier)
}

// KeltnerMid computes the Keltner Channel center EMA(close, period).
func KeltnerMid(high, low, close *Node, period int, multiplier float64) *Node {
	return keltnerBand("keltner-mid", high, low, close, period, multiplier)
}

// KeltnerLower computes EMA(close, period) - multiplier * ATR(high, low, close, period) (multiplier >= 0).
func KeltnerLower(high, low, close *Node, period int, multiplier float64) *Node {
	return keltnerBand("keltner-lower", high, low, close, period, multiplier)
}

// Keltner returns upper, mid, and lower Keltner Channel scalar nodes.
func Keltner(high, low, close *Node, period int, multiplier float64) (upper, middle, lower *Node) {
	return KeltnerUpper(high, low, close, period, multiplier),
		KeltnerMid(high, low, close, period, multiplier),
		KeltnerLower(high, low, close, period, multiplier)
}

// ParkinsonVol computes Parkinson's high-low range volatility estimator over period positive bars.
func ParkinsonVol(high, low *Node, period int) *Node {
	return periodIndicator("parkinson-vol", period, high, low)
}

// GarmanKlassVol computes Garman-Klass OHLC range volatility estimator over period positive bars.
func GarmanKlassVol(open, high, low, close *Node, period int) *Node {
	return periodIndicator("garman-klass-vol", period, open, high, low, close)
}

// YangZhangVol computes Yang-Zhang drift-independent OHLC volatility estimator (requires period >= 2).
func YangZhangVol(open, high, low, close *Node, period int) *Node {
	return periodIndicator("yang-zhang-vol", period, open, high, low, close)
}

func init() {
	RegisterOp(indicator(OpDef{Name: "tr", Family: "volatility", Arity: 3, Doc: "True range (first observation is warmup).", Lookback: lookbackFixed(1, 2),
		Step: func(NodeSpec) StepFn {
			return func(in []*ta.Series) float64 { return ta.TR(in[0], in[1], in[2]).Get(0) }
		},
		Batch: func(NodeSpec) BatchFn { return func(in [][]float64) []float64 { return tav.TR(in[0], in[1], in[2]) } },
		Expr:  plainExpr([]string{"ts.tr"}, fieldsHLC, func(in []*Node) *Node { return TR(in[0], in[1], in[2]) })}))
	RegisterOp(indicator(OpDef{Name: "atr", Family: "volatility", Arity: 3, Params: periodParams, MinPeriod: 1, Doc: "Average true range (Wilder RMA).", Lookback: lookbackPeriod,
		Step:  stepOf(func(in []*ta.Series, p int) *ta.Series { return ta.ATR(in[0], in[1], in[2], p) }),
		Batch: batchOf(func(in [][]float64, p int) []float64 { return tav.ATR(in[0], in[1], in[2], p) }),
		Expr:  periodExpr([]string{"ts.atr"}, fieldsHLC, func(in []*Node, p int) *Node { return ATR(in[0], in[1], in[2], p) })}))
	RegisterOp(indicator(OpDef{Name: "natr", Family: "volatility", Arity: 3, Params: periodParams, MinPeriod: 1, Doc: "Normalized ATR: 100 * ATR / close.", Lookback: lookbackPeriod,
		Step:  stepOf(func(in []*ta.Series, p int) *ta.Series { return ta.NATR(in[0], in[1], in[2], p) }),
		Batch: batchOf(func(in [][]float64, p int) []float64 { return tav.NATR(in[0], in[1], in[2], p) }),
		Expr:  periodExpr([]string{"ts.natr"}, fieldsHLC, func(in []*Node, p int) *Node { return NATR(in[0], in[1], in[2], p) })}))

	for _, v := range []struct {
		name, doc string
		pick      int
	}{{"bbands-upper", "Bollinger upper band (SMA + std_up population deviations).", 0}, {"bbands-middle", "Bollinger middle band (SMA).", 1}, {"bbands-lower", "Bollinger lower band (SMA - std_down deviations).", 2}} {
		RegisterOp(indicator(OpDef{Name: v.name, Family: "volatility", Arity: 1, MinPeriod: 1, Doc: v.doc,
			Params: []ParamDef{param("period", ParamPeriod), param("std_up", ParamNonNegative), param("std_down", ParamNonNegative)},
			Step: func(spec NodeSpec) StepFn {
				p, up, down := spec.period(), spec.Parameters["std_up"], spec.Parameters["std_down"]
				return func(in []*ta.Series) float64 {
					upper, middle, lower := ta.BBANDS(in[0], p, up, down)
					return [...]*ta.Series{upper, middle, lower}[v.pick].Get(0)
				}
			},
			Batch: func(spec NodeSpec) BatchFn {
				p, up, down := spec.period(), spec.Parameters["std_up"], spec.Parameters["std_down"]
				return func(in [][]float64) []float64 {
					upper, middle, lower := tav.BBANDS(in[0], p, up, down)
					return [...][]float64{upper, middle, lower}[v.pick]
				}
			},
			Expr: &ExprDef{Names: []string{"ts." + exprName(v.name)}, Build: func(in []*Node, p []float64) (*Node, error) {
				upper, middle, lower := BBands(in[0], int(p[0]), p[1], p[2])
				return [...]*Node{upper, middle, lower}[v.pick], nil
			}}}))
	}
	for _, v := range []struct {
		name, doc string
		pick      int
		lookback  func(NodeSpec) (int, int)
		aliases   []string
	}{
		{"keltner-upper", "Keltner upper band: EMA(close) + mult * ATR.", 0, lookbackPeriod, nil},
		{"keltner-mid", "Keltner centre line: EMA(close).", 1, nil, []string{"ts.keltner_middle"}},
		{"keltner-lower", "Keltner lower band: EMA(close) - mult * ATR.", 2, lookbackPeriod, nil},
	} {
		RegisterOp(indicator(OpDef{Name: v.name, Family: "volatility", Arity: 3, MinPeriod: 1, Doc: v.doc, Lookback: v.lookback,
			Params: []ParamDef{param("period", ParamPeriod), param("mult", ParamNonNegative)},
			Step: func(spec NodeSpec) StepFn {
				p, mult := spec.period(), spec.Parameters["mult"]
				return func(in []*ta.Series) float64 {
					upper, mid, lower := ta.KeltnerChannel(in[0], in[1], in[2], p, mult)
					return [...]*ta.Series{upper, mid, lower}[v.pick].Get(0)
				}
			},
			Batch: func(spec NodeSpec) BatchFn {
				p, mult := spec.period(), spec.Parameters["mult"]
				return func(in [][]float64) []float64 {
					upper, mid, lower := tav.KeltnerChannel(in[0], in[1], in[2], p, mult)
					return [...][]float64{upper, mid, lower}[v.pick]
				}
			},
			Expr: &ExprDef{Names: append([]string{"ts." + exprName(v.name)}, v.aliases...), Defaults: fieldsHLC, Build: func(in []*Node, p []float64) (*Node, error) {
				upper, mid, lower := Keltner(in[0], in[1], in[2], int(p[0]), p[1])
				return [...]*Node{upper, mid, lower}[v.pick], nil
			}}}))
	}
	for _, v := range []struct {
		name, doc string
		pick      int
		aliases   []string
	}{
		{"donchian-upper", "Rolling period high of the high series.", 0, nil},
		{"donchian-mid", "Midpoint of the Donchian channel.", 1, []string{"ts.donchian_middle"}},
		{"donchian-lower", "Rolling period low of the low series.", 2, nil},
	} {
		RegisterOp(indicator(OpDef{Name: v.name, Family: "volatility", Arity: 2, Params: periodParams, MinPeriod: 1, Doc: v.doc,
			Step: stepOf(func(in []*ta.Series, p int) *ta.Series {
				upper, mid, lower := ta.Donchian(in[0], in[1], p)
				return [...]*ta.Series{upper, mid, lower}[v.pick]
			}),
			Batch: batchOf(func(in [][]float64, p int) []float64 {
				upper, mid, lower := tav.Donchian(in[0], in[1], p)
				return [...][]float64{upper, mid, lower}[v.pick]
			}),
			Expr: periodExpr(append([]string{"ts." + exprName(v.name)}, v.aliases...), fieldsHL, func(in []*Node, p int) *Node {
				upper, mid, lower := Donchian(in[0], in[1], p)
				return [...]*Node{upper, mid, lower}[v.pick]
			})}))
	}
	RegisterOp(indicator(OpDef{Name: "parkinson-vol", Family: "volatility", Arity: 2, Params: periodParams, MinPeriod: 1, Doc: "Parkinson high-low range volatility estimator.",
		Step:  stepOf(func(in []*ta.Series, p int) *ta.Series { return ta.ParkinsonVol(in[0], in[1], p) }),
		Batch: batchOf(func(in [][]float64, p int) []float64 { return tav.ParkinsonVol(in[0], in[1], p) }),
		Expr:  periodExpr([]string{"ts.parkinson_vol"}, fieldsHL, func(in []*Node, p int) *Node { return ParkinsonVol(in[0], in[1], p) })}))
	RegisterOp(indicator(OpDef{Name: "garman-klass-vol", Family: "volatility", Arity: 4, Params: periodParams, MinPeriod: 1, Doc: "Garman-Klass OHLC volatility estimator.",
		Step:  stepOf(func(in []*ta.Series, p int) *ta.Series { return ta.GarmanKlassVol(in[0], in[1], in[2], in[3], p) }),
		Batch: batchOf(func(in [][]float64, p int) []float64 { return tav.GarmanKlassVol(in[0], in[1], in[2], in[3], p) }),
		Expr: periodExpr([]string{"ts.garman_klass_vol"}, fieldsOHLC, func(in []*Node, p int) *Node {
			return GarmanKlassVol(in[0], in[1], in[2], in[3], p)
		})}))
	RegisterOp(indicator(OpDef{Name: "yang-zhang-vol", Family: "volatility", Arity: 4, Params: periodParams, MinPeriod: 2, Doc: "Yang-Zhang drift-independent OHLC volatility estimator (window >= 2).", Lookback: lookbackPeriod,
		Step:  stepOf(func(in []*ta.Series, p int) *ta.Series { return ta.YangZhangVol(in[0], in[1], in[2], in[3], p) }),
		Batch: batchOf(func(in [][]float64, p int) []float64 { return tav.YangZhangVol(in[0], in[1], in[2], in[3], p) }),
		Expr: periodExpr([]string{"ts.yang_zhang_vol"}, fieldsOHLC, func(in []*Node, p int) *Node {
			return YangZhangVol(in[0], in[1], in[2], in[3], p)
		})}))
}
