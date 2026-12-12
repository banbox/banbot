package factor

import (
	"errors"
	"fmt"
	"math"

	ta "github.com/banbox/banta"
	"github.com/banbox/banta/tav"
)

// Core operators: pointwise arithmetic, window operators and the cross-sectional/group operators. Each is one
// OpDef: contract, kernel and expression form.

func noScalarParams(spec NodeSpec, _ int) error {
	if len(spec.Parameters) != 0 {
		return fmt.Errorf("factor: %s does not accept scalar parameters", spec.Operator)
	}
	return nil
}

func exprUnary(name string, build func(*Node) *Node) *ExprDef {
	return &ExprDef{Names: []string{name}, Build: func(in []*Node, _ []float64) (*Node, error) { return build(in[0]), nil }}
}

func exprBinary(name string, build func(a, b *Node) *Node) *ExprDef {
	return &ExprDef{Names: []string{name}, Build: func(in []*Node, _ []float64) (*Node, error) { return build(in[0], in[1]), nil }}
}

func withExpr(def OpDef, expr *ExprDef, doc string) OpDef {
	def.Expr, def.Doc, def.Family = expr, doc, "math"
	return def
}

func windowParam(name string, allowZero bool) ParamDef {
	return ParamDef{Name: name, Kind: ParamAny, Check: func(v float64) string {
		if allowZero && v == 0 {
			return ""
		}
		if v < 1 || v > MaxExprWindow || v != math.Trunc(v) {
			return fmt.Sprintf("window must be an integer in [1,%d] (lag also permits zero)", MaxExprWindow)
		}
		return ""
	}}
}

func init() {
	RegisterOp(OpDef{Name: "constant", Kind: OpPointwise, Family: "math", Arity: 0, Params: []ParamDef{{Name: "value", Kind: ParamAny}},
		Doc: "Broadcasts a finite constant on the decision grid.",
		Check: func(spec NodeSpec, _ int) error {
			if _, exists := spec.Parameters["value"]; !exists || len(spec.Parameters) != 1 {
				return errors.New("factor: constant requires one declared value")
			}
			return nil
		},
		Bind: func(spec NodeSpec) func([]Numeric) Numeric {
			value := numeric(spec.Parameters["value"])
			return func([]Numeric) Numeric { return value }
		}})
	for _, op := range []struct {
		def  OpDef
		expr *ExprDef
		doc  string
	}{
		{binaryOp("add", func(a, b float64) float64 { return a + b }), nil, "a + b"},
		{binaryOp("sub", func(a, b float64) float64 { return a - b }), nil, "a - b"},
		{binaryOp("mul", func(a, b float64) float64 { return a * b }), nil, "a * b"},
		{binaryOp("div", func(a, b float64) float64 { return a / b }), nil, "a / b"},
		{binaryOp("pow", math.Pow), exprBinary("pow", Pow), "a raised to b."},
		{binaryOp("min", math.Min), exprBinary("min", Min), "Smaller of a and b."},
		{binaryOp("max", math.Max), exprBinary("max", Max), "Larger of a and b."},
		{compareOp("gt", func(a, b float64) bool { return a > b }), exprBinary("gt", Gt), "1 when a > b, else 0."},
		{compareOp("ge", func(a, b float64) bool { return a >= b }), exprBinary("ge", Ge), "1 when a >= b, else 0."},
		{compareOp("lt", func(a, b float64) bool { return a < b }), exprBinary("lt", Lt), "1 when a < b, else 0."},
		{compareOp("le", func(a, b float64) bool { return a <= b }), exprBinary("le", Le), "1 when a <= b, else 0."},
		{unaryOp("neg", func(x float64) float64 { return -x }), nil, "-x"},
		{unaryOp("abs", math.Abs), exprUnary("abs", Abs), "Absolute value."},
		{unaryOp("log", math.Log), exprUnary("log", Log), "Natural logarithm; nonpositive input is invalid."},
		{unaryOp("sqrt", math.Sqrt), exprUnary("sqrt", Sqrt), "Square root; negative input is invalid."},
		{unaryOp("positive", func(x float64) float64 {
			if x <= 0 {
				return math.NaN()
			}
			return x
		}), exprUnary("positive", Positive), "Rejects nonpositive observations."},
		{unaryOp("sign", func(x float64) float64 {
			if x > 0 {
				return 1
			} else if x < 0 {
				return -1
			}
			return 0
		}), exprUnary("sign", Sign), "1, -1 or 0 by the sign of x."},
	} {
		def := op.def
		def.Check = noScalarParams
		RegisterOp(withExpr(def, op.expr, op.doc))
	}
	RegisterOp(withExpr(OpDef{Name: "clip", Kind: OpPointwise, Arity: 1, Params: []ParamDef{{Name: "lo", Kind: ParamAny}, {Name: "hi", Kind: ParamAny}},
		Check: func(spec NodeSpec, _ int) error {
			lo, okLo := spec.Parameters["lo"]
			hi, okHi := spec.Parameters["hi"]
			if !okLo || !okHi || len(spec.Parameters) != 2 {
				return errors.New("factor: clip requires lo and hi parameters")
			}
			if lo > hi {
				return errors.New("factor: clip requires lo <= hi")
			}
			return nil
		},
		Bind: func(spec NodeSpec) func([]Numeric) Numeric {
			lo, hi := spec.Parameters["lo"], spec.Parameters["hi"]
			return func(in []Numeric) Numeric {
				if in[0].Validity != Valid {
					return in[0]
				}
				value := in[0].Value
				if value < lo {
					value = lo
				} else if value > hi {
					value = hi
				}
				if value == 0 {
					value = 0 // normalize -0
				}
				return numeric(value)
			}
		}}, &ExprDef{Names: []string{"clip"}, Build: func(in []*Node, p []float64) (*Node, error) {
		if p[0] > p[1] {
			return nil, &ExprError{Arg: 1, Msg: "clip requires lo <= hi"}
		}
		return Clip(in[0], p[0], p[1]), nil
	}}, "Clamps x to [lo, hi]."))
	// where validates cond first; only the selected branch has to be Valid.
	RegisterOp(withExpr(OpDef{Name: "where", Kind: OpPointwise, Arity: 3, Check: noScalarParams, Bind: func(NodeSpec) func([]Numeric) Numeric {
		return func(in []Numeric) Numeric {
			if in[0].Validity != Valid {
				return normalized(in[0])
			}
			if in[0].Value > 0 {
				return normalized(in[1])
			}
			return normalized(in[2])
		}
	}}, &ExprDef{Names: []string{"where", "if_else"}, Build: func(in []*Node, _ []float64) (*Node, error) {
		return Where(in[0], in[1], in[2]), nil
	}}, "Selects the second argument when the first is valid and > 0, else the third."))
	RegisterOp(OpDef{Name: "linear", Kind: OpPointwise, Family: "math", Arity: -1, Doc: "Weighted sum of its dependencies (Go API).",
		Check: func(spec NodeSpec, count int) error {
			if count == 0 || len(spec.Parameters) != count {
				return errors.New("factor: linear requires one weight per dependency")
			}
			for i := 0; i < count; i++ {
				if _, exists := spec.Parameters[fmt.Sprintf("weight%d", i)]; !exists {
					return errors.New("factor: missing declared linear weight")
				}
			}
			return nil
		},
		Bind: func(spec NodeSpec) func([]Numeric) Numeric { return linearEvaluator(spec, len(spec.Parameters)) }})

	registerWindowOps()
	registerCrossSectionOps()
}

func windowCheck(spec NodeSpec, count int) error {
	if count != 1 {
		return fmt.Errorf("factor: %s requires one dependency", spec.Operator)
	}
	period := spec.Parameters["period"]
	if period < 1 || period != float64(int(period)) {
		return errors.New("factor: positive integer period required")
	}
	if spec.Operator == "stddev" {
		ddof := spec.Parameters["ddof"]
		if ddof < 0 || ddof >= period || ddof != float64(int(ddof)) {
			return errors.New("factor: invalid ddof")
		}
	}
	return nil
}

func registerWindowOps() {
	lookbackPast := func(spec NodeSpec) (int, int) { // lag/return: period observations back
		p := int(spec.Parameters["period"])
		return p, p + 1
	}
	lookbackWindow := func(spec NodeSpec) (int, int) { // ema/stddev: period observations, warm after period-1
		p := int(spec.Parameters["period"])
		return p - 1, p
	}
	periodOnly := []ParamDef{{Name: "period", Kind: ParamPeriod}}
	RegisterOp(OpDef{Name: "lag", Kind: OpWindow, Family: "ts", Arity: 1, Params: periodOnly, Check: windowCheck, Lookback: lookbackPast,
		Doc: "Value from window decision observations ago (0 returns x).",
		Step: func(spec NodeSpec) StepFn {
			period := spec.period()
			return func(in []*ta.Series) float64 { return in[0].Get(period) }
		},
		Batch: func(spec NodeSpec) BatchFn {
			period := spec.period()
			return func(in [][]float64) []float64 {
				out := make([]float64, len(in[0]))
				for i := range out {
					out[i] = math.NaN()
					if i >= period {
						out[i] = in[0][i-period]
					}
				}
				return out
			}
		},
		Expr: &ExprDef{Names: []string{"ts.lag"}, Params: func(int) []ParamDef { return []ParamDef{windowParam("period", true)} },
			Build: func(in []*Node, p []float64) (*Node, error) {
				if p[0] == 0 {
					return in[0], nil
				}
				return Lag(in[0], int(p[0])), nil
			}}})
	RegisterOp(OpDef{Name: "return", Kind: OpWindow, PropagatesInvalid: true, Family: "ts", Arity: 1, Params: periodOnly, Check: windowCheck, Lookback: lookbackPast,
		Doc: "Fractional change over window observations.",
		Step: func(spec NodeSpec) StepFn {
			period := spec.period()
			return func(in []*ta.Series) float64 { return ta.ROCR(in[0], period).Get(0) - 1 }
		},
		Batch: func(spec NodeSpec) BatchFn {
			period := spec.period()
			return func(in [][]float64) []float64 {
				out := tav.ROCR(in[0], period)
				for i := range out {
					out[i] -= 1
				}
				return out
			}
		},
		Expr: &ExprDef{Names: []string{"ts.return", "ts.ret"}, Params: func(int) []ParamDef { return []ParamDef{windowParam("period", false)} },
			Build: func(in []*Node, p []float64) (*Node, error) { return Return(in[0], int(p[0])), nil }}})
	RegisterOp(OpDef{Name: "ema", Kind: OpWindow, PropagatesInvalid: true, Family: "ts", Arity: 1, Params: periodOnly, Check: windowCheck, Lookback: lookbackWindow,
		Doc: "Exponential moving average seeded by the first window valid observations.",
		Step: func(spec NodeSpec) StepFn {
			period := spec.period()
			return func(in []*ta.Series) float64 { return ta.EMA(in[0], period).Get(0) }
		},
		Batch: func(spec NodeSpec) BatchFn {
			period := spec.period()
			return func(in [][]float64) []float64 {
				// v0.4.1 tav seeds from a contiguous window, while cached EMA seeds from the first period valid
				// observations. The declared skip-invalid policy uses a compact numeric view and restores invalid timestamps.
				data := in[0]
				compact := make([]float64, 0, len(data))
				for _, v := range data {
					if !math.IsNaN(v) {
						compact = append(compact, v)
					}
				}
				computed := tav.EMA(compact, period)
				values := make([]float64, len(data))
				next := 0
				for i, v := range data {
					values[i] = math.NaN()
					if !math.IsNaN(v) {
						values[i] = computed[next]
						next++
					}
				}
				return values
			}
		},
		Expr: &ExprDef{Names: []string{"ts.ema"}, Params: func(int) []ParamDef { return []ParamDef{windowParam("period", false)} },
			Build: func(in []*Node, p []float64) (*Node, error) { return EMA(in[0], int(p[0])), nil }}})
	RegisterOp(OpDef{Name: "stddev", Kind: OpWindow, PropagatesInvalid: true,
		// banta.StdDevBy keys its sub-series cache on period*10+ddof, which collides across distinct (period, ddof) pairs when ddof >= 10.
		Dedicated: func(spec NodeSpec) bool { return spec.Parameters["ddof"] >= 10 }, Family: "ts", Arity: 1, Params: []ParamDef{{Name: "period", Kind: ParamPeriod}, {Name: "ddof", Kind: ParamAny}}, Check: windowCheck, Lookback: lookbackWindow,
		Doc: "Rolling standard deviation with delta degrees of freedom ddof.",
		Step: func(spec NodeSpec) StepFn {
			period, ddof := spec.period(), int(spec.Parameters["ddof"])
			return func(in []*ta.Series) float64 {
				result, _ := ta.StdDevBy(in[0], period, ddof)
				return result.Get(0)
			}
		},
		Batch: func(spec NodeSpec) BatchFn {
			period, ddof := spec.period(), int(spec.Parameters["ddof"])
			return func(in [][]float64) []float64 {
				values, _ := tav.StdDevBy(in[0], period, ddof)
				return values
			}
		},
		Expr: &ExprDef{Names: []string{"ts.std"}, Params: func(int) []ParamDef {
			return []ParamDef{windowParam("period", false), {Name: "ddof", Kind: ParamAny}}
		}, Build: func(in []*Node, p []float64) (*Node, error) {
			if p[1] < 0 || p[1] >= p[0] || p[1] != math.Trunc(p[1]) {
				return nil, &ExprError{Arg: 2, Msg: "ddof must be an integer in [0,window)"}
			}
			return StdDev(in[0], int(p[0]), int(p[1])), nil
		}}})
}

// period is the integer "period" parameter of a spec.
func (s NodeSpec) period() int { return int(s.Parameters["period"]) }

func csCheck(parameterless bool, check func(spec NodeSpec) error) func(NodeSpec, int) error {
	return func(spec NodeSpec, count int) error {
		if count != 1 {
			return fmt.Errorf("factor: %s requires one dependency", spec.Operator)
		}
		if parameterless && len(spec.Parameters) != 0 {
			return fmt.Errorf("factor: %s does not accept scalar parameters", spec.Operator)
		}
		if check != nil {
			return check(spec)
		}
		return nil
	}
}

func registerCrossSectionOps() {
	cs := func(name, exprName, doc string, parameterless bool, build func(*Node) *Node) {
		RegisterOp(OpDef{Name: name, Kind: OpCrossSection, Family: "cs", Arity: 1, Doc: doc, Check: csCheck(parameterless && name != "rank" && name != "zscore" && name != "robust-zscore", nil),
			Expr: exprUnary(exprName, build)})
	}
	cs("rank", "cs.rank", "Cross-sectional rank among valid reference observations.", true, Rank)
	cs("pct-rank", "cs.pct_rank", "Cross-sectional percentile rank in [0, 1].", true, PctRank)
	cs("zscore", "cs.zscore", "Cross-sectional z-score over the reference pool.", true, ZScore)
	cs("robust-zscore", "cs.robust_zscore", "Median/MAD z-score over the reference pool.", true, RobustZScore)
	cs("cs-mean", "cs.mean", "Cross-sectional mean of the reference pool.", true, CsMean)
	cs("cs-sum", "cs.sum", "Cross-sectional sum of the reference pool.", true, CsSum)
	paramed := func(name, exprName, param, doc string, check func(float64) string, nodeCheck func(NodeSpec) error, build func(*Node, float64) *Node) {
		RegisterOp(OpDef{Name: name, Kind: OpCrossSection, Family: "cs", Arity: 1, Doc: doc, Params: []ParamDef{{Name: param, Kind: ParamAny, Check: check}},
			Check: csCheck(false, nodeCheck),
			Expr:  &ExprDef{Names: []string{exprName}, Build: func(in []*Node, p []float64) (*Node, error) { return build(in[0], p[0]), nil }}})
	}
	paramed("mad-winsorize", "cs.mad_winsorize", "multiple", "Clamps to median +/- multiple * 1.4826 * MAD.",
		func(v float64) string {
			if v <= 0 {
				return "MAD multiple must be positive"
			}
			return ""
		}, func(spec NodeSpec) error {
			if spec.Parameters["multiple"] <= 0 {
				return errors.New("factor: positive MAD multiple required")
			}
			return nil
		}, MADWinsorize)
	paramed("winsorize", "cs.winsorize", "tail", "Clamps to the tail and 1-tail quantiles of the reference pool.",
		func(v float64) string {
			if v < 0 || v >= .5 {
				return "winsorize tail must be [0,0.5)"
			}
			return ""
		}, func(spec NodeSpec) error {
			if q := spec.Parameters["tail"]; q < 0 || q >= 0.5 {
				return errors.New("factor: winsor tail must be [0,0.5)")
			}
			return nil
		}, Winsorize)
	paramed("quantile", "cs.quantile", "q", "Cross-sectional quantile q of the reference pool, broadcast.",
		func(v float64) string {
			if v < 0 || v > 1 {
				return "quantile must be [0,1]"
			}
			return ""
		}, func(spec NodeSpec) error {
			if q := spec.Parameters["q"]; q < 0 || q > 1 {
				return errors.New("factor: quantile must be [0,1]")
			}
			return nil
		}, Quantile)
	groupField := func(spec NodeSpec, count int) error {
		if count != 1 {
			return fmt.Errorf("factor: %s requires one dependency", spec.Operator)
		}
		if spec.Source == "" || spec.GroupField == "" {
			return errors.New("factor: group source/field required")
		}
		return nil
	}
	RegisterOp(OpDef{Name: "group-demean", Kind: OpGroup, Family: "group", Arity: 1, Check: groupField, Doc: "Subtracts the group mean of the classification field."})
	RegisterOp(OpDef{Name: "group-zscore", Kind: OpGroup, Family: "group", Arity: 1, Check: groupField, Doc: "Standardizes within the groups of the classification field."})
	RegisterOp(OpDef{Name: "residual", Kind: OpGroup, Family: "group", Arity: 2, Doc: "Residual of y regressed on x over the reference pool.",
		Check: func(_ NodeSpec, count int) error {
			if count != 2 {
				return errors.New("factor: residual requires y and x")
			}
			return nil
		}, Expr: &ExprDef{Names: []string{"group.residual"}, Build: func(in []*Node, _ []float64) (*Node, error) { return Residual(in[0], in[1]), nil }}})
	neutral := func(name string, minimum int, doc string) {
		RegisterOp(OpDef{Name: name, Kind: OpGroup, Family: "group", Arity: -1, Doc: doc,
			Check: func(_ NodeSpec, count int) error {
				if count < minimum {
					return errors.New("factor: neutralization needs response and exposures")
				}
				return nil
			}})
	}
	neutral("multi-residual", 2, "Residual of y on an intercept and the exposure columns.")
	neutral("weighted-residual", 3, "Weighted least-squares residual of y on the exposure columns.")
}
