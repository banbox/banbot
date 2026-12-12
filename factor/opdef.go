package factor

import (
	"fmt"
	"github.com/banbox/banbot/internal/registry"
	"math"
)

// OpKind classifies how an operator is evaluated.
type OpKind uint8

const (
	// OpPointwise operators map one row of valid inputs to one value, identically in Session and Batch.
	OpPointwise OpKind = iota + 1
	// OpTechnical operators are the banta/tav indicators described by indicatorDefinition.
	OpTechnical
)

// OpDef is the single declaration of an operator's name, kind and arity. A Bind
// function, when present, resolves the operator's parameters once at Compile
// time into the evaluator both the incremental Session and the Batch backend call, so no operator-name
// comparison happens per bar.
type OpDef struct {
	Name  string
	Kind  OpKind
	Arity int
	Bind  func(spec NodeSpec) func(inputs []Numeric) Numeric
}

// opRegistry holds pointwise operators; registration happens at init, lookups are concurrent.
var opRegistry = registry.New[string, OpDef]("factor.op")

// RegisterOp adds an operator to the registry. It is intended for init-time use
// and panics on duplicates or names already owned by the indicator table.
func RegisterOp(def OpDef) {
	if def.Name == "" || def.Kind == 0 {
		panic("factor: operator definition needs a name and kind")
	}
	if _, owned := indicatorDefinition(def.Name); owned {
		panic(fmt.Sprintf("factor: operator %q is an indicator", def.Name))
	}
	opRegistry.MustRegister(def.Name, def)
}

// LookupOp resolves a registered pointwise operator or an indicator by name.
func LookupOp(name string) (OpDef, bool) {
	if def, ok := opRegistry.Lookup(name); ok {
		return def, true
	}
	if contract, ok := indicatorDefinition(name); ok {
		return OpDef{Name: name, Kind: OpTechnical, Arity: contract.arity}, true
	}
	return OpDef{}, false
}

func pointwiseArity(operator string) (int, bool) {
	if def, ok := opRegistry.Lookup(operator); ok && def.Kind == OpPointwise {
		return def.Arity, true
	}
	return 0, false
}

func firstInvalid(inputs []Numeric) (Numeric, bool) {
	for _, input := range inputs {
		if input.Validity != Valid {
			return input, true
		}
	}
	return Numeric{}, false
}

func unaryOp(name string, f func(x float64) float64) OpDef {
	return OpDef{Name: name, Kind: OpPointwise, Arity: 1, Bind: func(NodeSpec) func([]Numeric) Numeric {
		return func(in []Numeric) Numeric {
			if in[0].Validity != Valid {
				return in[0]
			}
			return numeric(f(in[0].Value))
		}
	}}
}

func binaryOp(name string, f func(a, b float64) float64) OpDef {
	return OpDef{Name: name, Kind: OpPointwise, Arity: 2, Bind: func(NodeSpec) func([]Numeric) Numeric {
		return func(in []Numeric) Numeric {
			if in[0].Validity != Valid {
				return in[0]
			}
			if in[1].Validity != Valid {
				return in[1]
			}
			return numeric(f(in[0].Value, in[1].Value))
		}
	}}
}

func compareOp(name string, f func(a, b float64) bool) OpDef {
	return binaryOp(name, func(a, b float64) float64 {
		if f(a, b) {
			return 1
		}
		return 0
	})
}

func init() {
	RegisterOp(OpDef{Name: "constant", Kind: OpPointwise, Arity: 0, Bind: func(spec NodeSpec) func([]Numeric) Numeric {
		value := numeric(spec.Parameters["value"])
		return func([]Numeric) Numeric { return value }
	}})
	RegisterOp(binaryOp("add", func(a, b float64) float64 { return a + b }))
	RegisterOp(binaryOp("sub", func(a, b float64) float64 { return a - b }))
	RegisterOp(binaryOp("mul", func(a, b float64) float64 { return a * b }))
	RegisterOp(binaryOp("div", func(a, b float64) float64 { return a / b }))
	RegisterOp(binaryOp("pow", math.Pow))
	RegisterOp(binaryOp("min", math.Min))
	RegisterOp(binaryOp("max", math.Max))
	RegisterOp(compareOp("gt", func(a, b float64) bool { return a > b }))
	RegisterOp(compareOp("ge", func(a, b float64) bool { return a >= b }))
	RegisterOp(compareOp("lt", func(a, b float64) bool { return a < b }))
	RegisterOp(compareOp("le", func(a, b float64) bool { return a <= b }))
	RegisterOp(unaryOp("neg", func(x float64) float64 { return -x }))
	RegisterOp(unaryOp("abs", math.Abs))
	RegisterOp(unaryOp("log", math.Log))
	RegisterOp(unaryOp("sqrt", math.Sqrt))
	RegisterOp(unaryOp("positive", func(x float64) float64 {
		if x <= 0 {
			return math.NaN()
		}
		return x
	}))
	RegisterOp(unaryOp("sign", func(x float64) float64 {
		if x > 0 {
			return 1
		} else if x < 0 {
			return -1
		}
		return 0
	}))
	RegisterOp(OpDef{Name: "clip", Kind: OpPointwise, Arity: 1, Bind: func(spec NodeSpec) func([]Numeric) Numeric {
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
	}})
	// where validates cond first; only the selected branch has to be Valid.
	RegisterOp(OpDef{Name: "where", Kind: OpPointwise, Arity: 3, Bind: func(NodeSpec) func([]Numeric) Numeric {
		return func(in []Numeric) Numeric {
			if in[0].Validity != Valid {
				return normalized(in[0])
			}
			if in[0].Value > 0 {
				return normalized(in[1])
			}
			return normalized(in[2])
		}
	}})
}

// linearEvaluator binds the declared weights of a "linear" node into a dense
// slice once. It is shared by Session and Batch.
func linearEvaluator(spec NodeSpec, arity int) func([]Numeric) Numeric {
	weights := make([]float64, arity)
	for i := range weights {
		weights[i] = spec.Parameters[fmt.Sprintf("weight%d", i)]
	}
	return func(in []Numeric) Numeric {
		value := 0.0
		for i, input := range in {
			if input.Validity != Valid {
				return input
			}
			value += input.Value * weights[i]
		}
		return numeric(value)
	}
}

// nodeKind is the evaluation strategy a compiledNode was bound to at Compile time.
type nodeKind uint8

const (
	kindUnsupported nodeKind = iota
	kindAsOf
	kindFinField
	kindMember
	kindStaleFlag
	kindFresh
	kindField
	kindRefField
	kindSectorCode
	kindCustom
	kindBound // pointwise / linear evaluator in compiledNode.bound
	kindTechnical
	kindLag
	kindReturn
	kindEMA
	kindStddev
	kindCrossSection
)

func (k nodeKind) isSide() bool { return k >= kindFinField && k <= kindFresh }

// bindNode resolves the evaluation strategy of n once, in the precedence the
// incremental evaluator applies: leaves first, then custom, pointwise, linear,
// indicators and window operators.
func bindNode(n *compiledNode) {
	op := n.spec.Operator
	switch op {
	case opAsOfNode:
		n.kind = kindAsOf
		return
	case opFinField:
		n.kind = kindFinField
		return
	case opMember:
		n.kind = kindMember
		return
	case opStaleFlag:
		n.kind = kindStaleFlag
		return
	case opFresh:
		n.kind = kindFresh
		return
	case "field":
		n.kind = kindField
		return
	case opRefField:
		n.kind = kindRefField
		return
	case "sector-code":
		n.kind = kindSectorCode
		return
	}
	if n.evaluate != nil {
		n.kind = kindCustom
		return
	}
	if def, ok := opRegistry.Lookup(op); ok && def.Kind == OpPointwise {
		n.kind, n.bound = kindBound, def.Bind(n.spec)
		return
	}
	if op == "linear" {
		n.kind, n.bound = kindBound, linearEvaluator(n.spec, len(n.inputs))
		return
	}
	if _, ok := indicatorDefinition(op); ok {
		n.kind = kindTechnical
		return
	}
	switch op {
	case "lag":
		n.kind = kindLag
	case "return":
		n.kind = kindReturn
	case "ema":
		n.kind = kindEMA
	case "stddev":
		n.kind = kindStddev
	}
}
