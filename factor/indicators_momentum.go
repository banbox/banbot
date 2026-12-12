package factor

import (
	ta "github.com/banbox/banta"
	"github.com/banbox/banta/tav"
)

// Momentum and oscillator family: builders and registrations.

// RSI is Wilder's relative strength index on a 0–100 scale.
func RSI(input *Node, period int) *Node { return periodIndicator("rsi", period, input) }

// ROC returns percentage change; Return returns fractional change.
func ROC(input *Node, period int) *Node { return periodIndicator("roc", period, input) }

// MOM returns the difference from the observation period valid samples ago.
func MOM(input *Node, period int) *Node { return periodIndicator("mom", period, input) }

// CCI accepts a price expression, commonly (high + low + close) / 3.
func CCI(input *Node, period int) *Node { return periodIndicator("cci", period, input) }

// Stoch returns raw stochastic %K, without additional K/D smoothing.
func Stoch(high, low, close *Node, period int) *Node {
	return periodIndicator("stoch", period, high, low, close)
}

// WillR returns Williams %R on the conventional -100–0 scale.
func WillR(high, low, close *Node, period int) *Node {
	return periodIndicator("willr", period, high, low, close)
}

// MFI returns the money flow index using typical price and volume.
func MFI(high, low, close, volume *Node, period int) *Node {
	return periodIndicator("mfi", period, high, low, close, volume)
}

// MACD returns the fast-minus-slow EMA line, its signal EMA, and line-minus-
// signal histogram. Each output is an independently usable scalar DAG node.
func MACD(input *Node, fast, slow, signal int) (line, signalLine, hist *Node) {
	makeNode := func(operator string) *Node {
		n := technicalNode(operator, input)
		n.Spec.Parameters = map[string]float64{"fast": float64(fast), "slow": float64(slow), "signal": float64(signal)}
		return n
	}
	return makeNode("macd"), makeNode("macd-signal"), makeNode("macd-hist")
}

// STC computes the Schaff Trend Cycle in [0, 100] with fast < slow EMA lengths and stochastic cycle window.
func STC(input *Node, fast, slow, cycle int) *Node {
	n := technicalNode("stc", input)
	n.Spec.Parameters = map[string]float64{"fast": float64(fast), "slow": float64(slow), "cycle": float64(cycle)}
	return n
}

func init() {
	single := func(name, doc string, step func([]*ta.Series, int) *ta.Series, batch func([][]float64, int) []float64, build func(*Node, int) *Node, lookback func(NodeSpec) (int, int)) {
		RegisterOp(indicator(OpDef{Name: name, Family: "momentum", Arity: 1, Params: periodParams, MinPeriod: 1, Doc: doc, Lookback: lookback,
			Step: stepOf(step), Batch: batchOf(batch),
			Expr: periodExpr([]string{"ts." + name}, nil, func(in []*Node, p int) *Node { return build(in[0], p) })}))
	}
	RegisterOp(indicator(OpDef{Name: "rsi", Family: "momentum", Arity: 1, Params: periodParams, MinPeriod: 1, Doc: "Wilder relative strength index (0-100).", Lookback: lookbackPeriod,
		Step:  stepOf(func(in []*ta.Series, p int) *ta.Series { return technicalRSI(in[0], p) }),
		Batch: batchOf(func(in [][]float64, p int) []float64 { return tav.RSI(in[0], p) }),
		Expr:  periodExpr([]string{"ts.rsi"}, nil, func(in []*Node, p int) *Node { return RSI(in[0], p) })}))
	single("roc", "Percentage change over window observations.",
		func(in []*ta.Series, p int) *ta.Series { return ta.ROC(in[0], p) },
		func(in [][]float64, p int) []float64 { return tav.ROC(in[0], p) }, ROC, lookbackPeriod)
	single("mom", "Difference from the observation window valid samples ago.",
		func(in []*ta.Series, p int) *ta.Series { return ta.MOM(in[0], p) },
		func(in [][]float64, p int) []float64 { return tav.MOM(in[0], p) }, MOM, lookbackPeriod)
	single("cci", "Commodity channel index of a price expression.",
		func(in []*ta.Series, p int) *ta.Series { return ta.CCI(in[0], p) },
		func(in [][]float64, p int) []float64 { return tav.CCI(in[0], p) }, CCI, nil)
	RegisterOp(indicator(OpDef{Name: "stoch", Family: "momentum", Arity: 3, Params: periodParams, MinPeriod: 1, Doc: "Raw stochastic %K (no K/D smoothing).",
		Step:  stepOf(func(in []*ta.Series, p int) *ta.Series { return ta.Stoch(in[0], in[1], in[2], p) }),
		Batch: batchOf(func(in [][]float64, p int) []float64 { return tav.Stoch(in[0], in[1], in[2], p) }),
		Expr:  periodExpr([]string{"ts.stoch"}, fieldsHLC, func(in []*Node, p int) *Node { return Stoch(in[0], in[1], in[2], p) })}))
	RegisterOp(indicator(OpDef{Name: "willr", Family: "momentum", Arity: 3, Params: periodParams, MinPeriod: 1, Doc: "Williams %R (-100 to 0).",
		Step:  stepOf(func(in []*ta.Series, p int) *ta.Series { return ta.WillRHL(in[0], in[1], in[2], p) }),
		Batch: batchOf(func(in [][]float64, p int) []float64 { return tav.WillR(in[0], in[1], in[2], p) }),
		Expr:  periodExpr([]string{"ts.willr"}, fieldsHLC, func(in []*Node, p int) *Node { return WillR(in[0], in[1], in[2], p) })}))
	RegisterOp(indicator(OpDef{Name: "mfi", Family: "volume", Arity: 4, Params: periodParams, MinPeriod: 1, Doc: "Money flow index from typical price and volume.",
		Step:  stepOf(func(in []*ta.Series, p int) *ta.Series { return ta.MFIHLCV(in[0], in[1], in[2], in[3], p) }),
		Batch: batchOf(func(in [][]float64, p int) []float64 { return tav.MFI(in[0], in[1], in[2], in[3], p) }),
		Expr:  periodExpr([]string{"ts.mfi"}, fieldsHLCV, func(in []*Node, p int) *Node { return MFI(in[0], in[1], in[2], in[3], p) })}))

	// macd family: one line, one signal and one histogram node sharing (fast, slow, signal).
	macdLookback := func(spec NodeSpec) (int, int) { return int(spec.Parameters["slow"]) - 1, int(spec.Parameters["slow"]) }
	signalLookback := func(spec NodeSpec) (int, int) {
		length := int(spec.Parameters["slow"] + spec.Parameters["signal"] - 1)
		return length - 1, length
	}
	for _, v := range []struct {
		name, expr, doc string
		lookback        func(NodeSpec) (int, int)
		step            func(line, signal *ta.Series) float64
		batch           func(line, signal []float64) []float64
		pick            func(l, s, h *Node) *Node
	}{
		{"macd", "ts.macd", "MACD line: fast EMA minus slow EMA.", macdLookback,
			func(l, s *ta.Series) float64 { return l.Get(0) }, func(l, s []float64) []float64 { return l },
			func(l, s, h *Node) *Node { return l }},
		{"macd-signal", "ts.macd_signal", "MACD signal line: EMA of the MACD line.", signalLookback,
			func(l, s *ta.Series) float64 { return s.Get(0) }, func(l, s []float64) []float64 { return s },
			func(l, s, h *Node) *Node { return s }},
		{"macd-hist", "ts.macd_hist", "MACD histogram: line minus signal.", signalLookback,
			func(l, s *ta.Series) float64 { return l.Get(0) - s.Get(0) },
			func(l, s []float64) []float64 {
				for i := range l {
					l[i] -= s[i]
				}
				return l
			}, func(l, s, h *Node) *Node { return h }},
	} {
		RegisterOp(indicator(OpDef{Name: v.name, Family: "momentum", Arity: 1, Params: intParams("fast", "slow", "signal"), MinPeriod: 1, Doc: v.doc, Lookback: v.lookback,
			Step: func(spec NodeSpec) StepFn {
				f, s, g := int(spec.Parameters["fast"]), int(spec.Parameters["slow"]), int(spec.Parameters["signal"])
				return func(in []*ta.Series) float64 {
					line, signal := ta.MACD(in[0], f, s, g)
					return v.step(line, signal)
				}
			},
			Batch: func(spec NodeSpec) BatchFn {
				f, s, g := int(spec.Parameters["fast"]), int(spec.Parameters["slow"]), int(spec.Parameters["signal"])
				return func(in [][]float64) []float64 {
					line, signal := tav.MACD(in[0], f, s, g)
					return v.batch(line, signal)
				}
			},
			Expr: &ExprDef{Names: []string{v.expr}, Build: func(in []*Node, p []float64) (*Node, error) {
				if p[0] >= p[1] {
					return nil, &ExprError{Arg: -1, Msg: "MACD requires fast < slow"}
				}
				l, s, h := MACD(in[0], int(p[0]), int(p[1]), int(p[2]))
				return v.pick(l, s, h), nil
			}}}))
	}
	RegisterOp(indicator(OpDef{Name: "stc", Family: "momentum", Arity: 1, Params: intParams("fast", "slow", "cycle"), MinPeriod: 1, Doc: "Schaff trend cycle in [0, 100] (fast < slow).", Lookback: macdLookback,
		Step: func(spec NodeSpec) StepFn {
			f, s, c := int(spec.Parameters["fast"]), int(spec.Parameters["slow"]), int(spec.Parameters["cycle"])
			return func(in []*ta.Series) float64 { return ta.STC(in[0], c, f, s, 0.5).Get(0) }
		},
		Batch: func(spec NodeSpec) BatchFn {
			f, s, c := int(spec.Parameters["fast"]), int(spec.Parameters["slow"]), int(spec.Parameters["cycle"])
			return func(in [][]float64) []float64 { return tav.STC(in[0], c, f, s, 0.5) }
		},
		Expr: &ExprDef{Names: []string{"ts.stc"}, Build: func(in []*Node, p []float64) (*Node, error) {
			if p[0] >= p[1] {
				return nil, &ExprError{Arg: -1, Msg: "STC requires fast < slow"}
			}
			return STC(in[0], int(p[0]), int(p[1]), int(p[2])), nil
		}}}))
}
