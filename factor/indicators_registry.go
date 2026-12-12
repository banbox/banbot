package factor

import (
	"strings"

	ta "github.com/banbox/banta"
)

// MaxIndicatorPeriod bounds the history needed by technical indicator nodes.
const MaxIndicatorPeriod = 10_000

func technicalNode(operator string, inputs ...*Node) *Node {
	n := node(operator, TS, inputs...)
	n.Spec.Version = "indicators-1/banta-0.4.1"
	return n
}

func periodIndicator(operator string, period int, inputs ...*Node) *Node {
	n := technicalNode(operator, inputs...)
	n.Spec.Parameters["period"] = float64(period)
	return n
}

// Parameter declarations shared by many indicators.
var (
	periodParams = []ParamDef{{Name: "period", Kind: ParamPeriod}}
	noParams     []ParamDef
)

func intParams(names ...string) []ParamDef {
	out := make([]ParamDef, len(names))
	for i, n := range names {
		out[i] = ParamDef{Name: n, Kind: ParamPeriod}
	}
	return out
}

func param(name string, kind ParamKind) ParamDef { return ParamDef{Name: name, Kind: kind} }

// Canonical kline field tuples of the expression shorthand.
var (
	fieldsHL     = []string{"high", "low"}
	fieldsHLC    = []string{"high", "low", "close"}
	fieldsHLCV   = []string{"high", "low", "close", "volume"}
	fieldsOHLC   = []string{"open", "high", "low", "close"}
	fieldsCV     = []string{"close", "volume"}
	fieldsVolBuy = []string{"volume", "buy_volume"}
)

// indicator fills the defaults every technical operator shares.
func indicator(def OpDef) OpDef {
	def.Kind = OpTechnical
	if def.Node == "" {
		def.Node = TS
	}
	return def
}

// stepOf adapts a banta call on the dedicated input series to a bound StepFn over the integer period.
func stepOf(f func(in []*ta.Series, period int) *ta.Series) func(NodeSpec) StepFn {
	return func(spec NodeSpec) StepFn {
		period := spec.period()
		return func(in []*ta.Series) float64 { return f(in, period).Get(0) }
	}
}

// batchOf adapts a tav call to a bound BatchFn over the integer period.
func batchOf(f func(in [][]float64, period int) []float64) func(NodeSpec) BatchFn {
	return func(spec NodeSpec) BatchFn {
		period := spec.period()
		return func(in [][]float64) []float64 { return f(in, period) }
	}
}

// periodExpr is the expression form `name([fields,] period)` that builds with a period.
func periodExpr(names []string, defaults []string, build func(in []*Node, period int) *Node) *ExprDef {
	return &ExprDef{Names: names, Defaults: defaults, Build: func(in []*Node, p []float64) (*Node, error) {
		return build(in, int(p[0])), nil
	}}
}

// plainExpr is the parameterless form `name([fields])`.
func plainExpr(names []string, defaults []string, build func(in []*Node) *Node) *ExprDef {
	return &ExprDef{Names: names, Defaults: defaults, Build: func(in []*Node, _ []float64) (*Node, error) { return build(in), nil }}
}

func lookbackFixed(warmup, retention int) func(NodeSpec) (int, int) {
	return func(NodeSpec) (int, int) { return warmup, retention }
}

// lookbackPeriod is the common "period observations, retention period+1" lookback of Wilder-style indicators.
func lookbackPeriod(spec NodeSpec) (int, int) { p := spec.period(); return p, p + 1 }

// exprName is the expression-language spelling of an operator name.
func exprName(op string) string { return strings.ReplaceAll(op, "-", "_") }
