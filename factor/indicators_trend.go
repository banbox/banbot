package factor

import (
	"math"

	ta "github.com/banbox/banta"
	"github.com/banbox/banta/tav"
)

// Trend and directional-movement family: builders and registrations.

// ADX computes Wilder's Average Directional Index on a 0–100 scale.
func ADX(high, low, close *Node, period int) *Node {
	return periodIndicator("adx", period, high, low, close)
}

// PlusDI computes Wilder's +DI directional indicator on a 0–100 scale.
func PlusDI(high, low, close *Node, period int) *Node {
	return periodIndicator("dmi-plus", period, high, low, close)
}

// MinusDI computes Wilder's -DI directional indicator on a 0–100 scale.
func MinusDI(high, low, close *Node, period int) *Node {
	return periodIndicator("dmi-minus", period, high, low, close)
}

// DMI returns +DI, -DI, and ADX as independent scalar DAG nodes.
func DMI(high, low, close *Node, period int) (plusDI, minusDI, adx *Node) {
	return PlusDI(high, low, close, period), MinusDI(high, low, close, period), ADX(high, low, close, period)
}

// CHOP computes the Choppiness Index 100 * log10(sum(ATR(1), period) / (highest - lowest)) / log10(period) (requires period >= 2).
func CHOP(high, low, close *Node, period int) *Node {
	return periodIndicator("chop", period, high, low, close)
}

// AroonUp computes Aroon Up in [0, 100] over a (period+1)-observation window.
func AroonUp(high, low *Node, period int) *Node {
	return periodIndicator("aroon-up", period, high, low)
}

// AroonDown computes Aroon Down in [0, 100] over a (period+1)-observation window.
func AroonDown(high, low *Node, period int) *Node {
	return periodIndicator("aroon-down", period, high, low)
}

// AroonOsc computes the Aroon Oscillator (AroonUp - AroonDown) in [-100, 100].
func AroonOsc(high, low *Node, period int) *Node {
	return periodIndicator("aroon-osc", period, high, low)
}

// Aroon returns AroonUp, AroonDown, and AroonOsc as independent scalar DAG nodes.
func Aroon(high, low *Node, period int) (up, down, osc *Node) {
	return AroonUp(high, low, period), AroonDown(high, low, period), AroonOsc(high, low, period)
}

// VortexPlus computes the positive Vortex movement VI+ over period observations.
func VortexPlus(high, low, close *Node, period int) *Node {
	return periodIndicator("vortex-plus", period, high, low, close)
}

// VortexMinus computes the negative Vortex movement VI- over period observations.
func VortexMinus(high, low, close *Node, period int) *Node {
	return periodIndicator("vortex-minus", period, high, low, close)
}

// Vortex returns VI+ and VI- as independent scalar DAG nodes.
func Vortex(high, low, close *Node, period int) (plus, minus *Node) {
	return VortexPlus(high, low, close, period), VortexMinus(high, low, close, period)
}

// Supertrend computes the ratcheted ATR-band Supertrend trailing stop line (multiplier > 0).
func Supertrend(high, low, close *Node, period int, multiplier float64) *Node {
	n := periodIndicator("supertrend", period, high, low, close)
	n.Spec.Parameters["mult"] = multiplier
	return n
}

// SupertrendDir computes the Supertrend regime direction (+1 bullish, -1 bearish; multiplier > 0).
func SupertrendDir(high, low, close *Node, period int, multiplier float64) *Node {
	n := periodIndicator("supertrend-dir", period, high, low, close)
	n.Spec.Parameters["mult"] = multiplier
	return n
}

// SAR computes Wilder's Parabolic SAR with initial AF start > 0, increment inc > 0, and cap max >= start.
func SAR(high, low *Node, start, inc, max float64) *Node {
	n := technicalNode("sar", high, low)
	n.Spec.Parameters["start"] = start
	n.Spec.Parameters["inc"] = inc
	n.Spec.Parameters["max"] = max
	return n
}

// IchimokuConversion computes the Ichimoku Tenkan-sen midpoint (Highest(high, period) + Lowest(low, period)) / 2.
func IchimokuConversion(high, low *Node, period int) *Node {
	return periodIndicator("ichimoku-conversion", period, high, low)
}

// IchimokuBase computes the Ichimoku Kijun-sen midpoint (Highest(high, period) + Lowest(low, period)) / 2.
func IchimokuBase(high, low *Node, period int) *Node {
	return periodIndicator("ichimoku-base", period, high, low)
}

func init() {
	hlc := func(name, doc string, minPeriod int, lookback func(NodeSpec) (int, int), step func(in []*ta.Series, p int) *ta.Series, batch func(in [][]float64, p int) []float64, build func(h, l, c *Node, p int) *Node, aliases ...string) {
		RegisterOp(indicator(OpDef{Name: name, Family: "trend", Arity: 3, Params: periodParams, MinPeriod: minPeriod, Doc: doc, Lookback: lookback,
			Step: stepOf(step), Batch: batchOf(batch),
			Expr: periodExpr(append([]string{"ts." + exprName(name)}, aliases...), fieldsHLC, func(in []*Node, p int) *Node { return build(in[0], in[1], in[2], p) })}))
	}
	dmi := func(name, doc string, build func(h, l, c *Node, p int) *Node, lookback func(NodeSpec) (int, int), aliases ...string) {
		hlc(name, doc, 1, lookback,
			func(in []*ta.Series, p int) *ta.Series { return technicalDMI(name, in[0], in[1], in[2], p) },
			func(in [][]float64, p int) []float64 { return technicalDMIBatch(name, in[0], in[1], in[2], p) }, build, aliases...)
	}
	dmi("adx", "Wilder average directional index (0-100).", ADX, func(spec NodeSpec) (int, int) { p := spec.period(); return 2*p - 1, 2 * p })
	dmi("dmi-plus", "Wilder +DI (0-100).", PlusDI, lookbackPeriod, "ts.plus_di")
	dmi("dmi-minus", "Wilder -DI (0-100).", MinusDI, lookbackPeriod, "ts.minus_di")
	hlc("chop", "Choppiness index (window >= 2).", 2, lookbackPeriod,
		func(in []*ta.Series, p int) *ta.Series { return ta.CHOPHLC(in[0], in[1], in[2], p) },
		func(in [][]float64, p int) []float64 { return tav.CHOP(in[0], in[1], in[2], p) }, CHOP)
	for _, v := range []struct {
		name, doc string
		build     func(h, l, c *Node, p int) *Node
		minus     bool
	}{{"vortex-plus", "Positive vortex movement VI+.", VortexPlus, false}, {"vortex-minus", "Negative vortex movement VI-.", VortexMinus, true}} {
		hlc(v.name, v.doc, 1, lookbackPeriod,
			func(in []*ta.Series, p int) *ta.Series {
				plus, minus := ta.Vortex(in[0], in[1], in[2], p)
				if v.minus {
					return minus
				}
				return plus
			},
			func(in [][]float64, p int) []float64 {
				plus, minus := tav.Vortex(in[0], in[1], in[2], p)
				if v.minus {
					return minus
				}
				return plus
			}, v.build)
	}

	// aroon-up/down/osc derive from the bars since the (p+1)-window high and low.
	for _, v := range []struct {
		name, doc string
		step      func(up, down float64) float64
		batch     func(up, osc, down []float64) []float64
		build     func(h, l *Node, p int) *Node
	}{
		{"aroon-up", "Aroon Up in [0, 100].", func(up, _ float64) float64 { return up }, func(up, _, _ []float64) []float64 { return up }, AroonUp},
		{"aroon-down", "Aroon Down in [0, 100].", func(_, down float64) float64 { return down }, func(_, _, down []float64) []float64 { return down }, AroonDown},
		{"aroon-osc", "Aroon oscillator in [-100, 100].", func(up, down float64) float64 { return up - down }, func(_, osc, _ []float64) []float64 { return osc }, AroonOsc},
	} {
		RegisterOp(indicator(OpDef{Name: v.name, Family: "trend", Arity: 2, Params: periodParams, MinPeriod: 1, Doc: v.doc, Lookback: lookbackPeriod,
			Step: func(spec NodeSpec) StepFn {
				p := spec.period()
				fac := -100.0 / float64(p)
				return func(in []*ta.Series) float64 {
					hb := ta.HighestBar(in[0], p+1).Get(0)
					lb := ta.LowestBar(in[1], p+1).Get(0)
					if math.IsNaN(hb) || math.IsNaN(lb) {
						return math.NaN()
					}
					return v.step(fac*hb+100.0, fac*lb+100.0)
				}
			},
			Batch: batchOf(func(in [][]float64, p int) []float64 {
				up, osc, down := tav.Aroon(in[0], in[1], p)
				return v.batch(up, osc, down)
			}),
			Expr: periodExpr([]string{"ts." + exprName(v.name)}, fieldsHL, func(in []*Node, p int) *Node { return v.build(in[0], in[1], p) })}))
	}

	// supertrend line and direction share the ratcheted ATR band; mult is positive.
	for _, v := range []struct {
		name, doc string
		dir       bool
		build     func(h, l, c *Node, p int, mult float64) *Node
	}{{"supertrend", "Ratcheted ATR-band trailing stop line.", false, Supertrend}, {"supertrend-dir", "Supertrend regime direction (+1/-1).", true, SupertrendDir}} {
		RegisterOp(indicator(OpDef{Name: v.name, Family: "trend", Arity: 3, Params: []ParamDef{param("period", ParamPeriod), param("mult", ParamPositive)}, MinPeriod: 1, Doc: v.doc, Lookback: lookbackPeriod,
			Step: func(spec NodeSpec) StepFn {
				p, mult := spec.period(), spec.Parameters["mult"]
				return func(in []*ta.Series) float64 {
					line, dir := ta.SupertrendDir(in[0], in[1], in[2], p, mult)
					if v.dir {
						return dir.Get(0)
					}
					return line.Get(0)
				}
			},
			Batch: func(spec NodeSpec) BatchFn {
				p, mult := spec.period(), spec.Parameters["mult"]
				return func(in [][]float64) []float64 {
					line, dir := tav.SupertrendDir(in[0], in[1], in[2], p, mult)
					if v.dir {
						return dir
					}
					return line
				}
			},
			Expr: &ExprDef{Names: []string{"ts." + exprName(v.name)}, Defaults: fieldsHLC, Build: func(in []*Node, p []float64) (*Node, error) {
				return v.build(in[0], in[1], in[2], int(p[0]), p[1]), nil
			}}}))
	}
	RegisterOp(indicator(OpDef{Name: "sar", Family: "trend", Arity: 2, Params: []ParamDef{param("start", ParamPositive), param("inc", ParamPositive), param("max", ParamPositive)},
		Doc:      "Wilder parabolic SAR (start, inc, max; defaults 0.02/0.02/0.2).",
		Lookback: lookbackFixed(1, 2),
		Step: func(spec NodeSpec) StepFn {
			start, inc, maxAF := spec.Parameters["start"], spec.Parameters["inc"], spec.Parameters["max"]
			return func(in []*ta.Series) float64 { return technicalSAR(in[0], in[1], start, inc, maxAF).Get(0) }
		},
		Batch: func(spec NodeSpec) BatchFn {
			start, inc, maxAF := spec.Parameters["start"], spec.Parameters["inc"], spec.Parameters["max"]
			return func(in [][]float64) []float64 { return technicalSARBatch(in[0], in[1], start, inc, maxAF) }
		},
		Expr: &ExprDef{Names: []string{"ts.sar"}, Defaults: fieldsHL, Signature: "ts.sar([high, low,] [start, inc, max])", Params: func(argc int) []ParamDef {
			if argc == 0 || argc == 2 {
				return nil
			}
			return []ParamDef{param("start", ParamPositive), param("inc", ParamPositive), param("max", ParamPositive)}
		}, Build: func(in []*Node, p []float64) (*Node, error) {
			if len(p) == 0 {
				return SAR(in[0], in[1], 0.02, 0.02, 0.2), nil
			}
			if p[2] < p[0] {
				return nil, &ExprError{Arg: -1, Msg: "SAR requires max >= start"}
			}
			return SAR(in[0], in[1], p[0], p[1], p[2]), nil
		}}}))
	for _, v := range []struct {
		name, doc string
		build     func(h, l *Node, p int) *Node
	}{{"ichimoku-conversion", "Ichimoku conversion line (midpoint of the period high and low).", IchimokuConversion}, {"ichimoku-base", "Ichimoku base line (midpoint of the period high and low).", IchimokuBase}} {
		RegisterOp(indicator(OpDef{Name: v.name, Family: "trend", Arity: 2, Params: periodParams, MinPeriod: 1, Doc: v.doc,
			Step: stepOf(func(in []*ta.Series, p int) *ta.Series {
				_, mid, _ := ta.Donchian(in[0], in[1], p)
				return mid
			}),
			Batch: batchOf(func(in [][]float64, p int) []float64 {
				_, mid, _ := tav.Donchian(in[0], in[1], p)
				return mid
			}),
			Expr: periodExpr([]string{"ts." + exprName(v.name)}, fieldsHL, func(in []*Node, p int) *Node { return v.build(in[0], in[1], p) })}))
	}
}
