package factor

import (
	"fmt"
	"math"
	"strings"

	"github.com/banbox/banbot/internal/registry"
	ta "github.com/banbox/banta"
)

// OpKind classifies how an operator is evaluated.
type OpKind uint8

const (
	// OpPointwise operators map one row of valid inputs to one value, identically in Session and Batch.
	OpPointwise OpKind = iota + 1
	// OpTechnical operators are the banta/tav indicators: an incremental Step kernel plus an optional vectorized Batch override.
	OpTechnical
	// OpWindow operators (lag/return/ema/stddev) read the retained history of their input node.
	OpWindow
	// OpCrossSection operators evaluate one column across the reference universe at a barrier.
	OpCrossSection
	// OpGroup operators are cross-sectional operators partitioned or regressed by group/exposure columns.
	OpGroup
)

// ParamKind classifies a numeric operator parameter for validation.
type ParamKind uint8

const (
	ParamPeriod       ParamKind = iota // integer in [MinPeriod, MaxIndicatorPeriod]
	ParamNonNegative                   // finite >= 0
	ParamPositive                      // finite > 0
	ParamUnitInterval                  // finite in [0, 1]
	ParamAny                           // any finite number (Check applies)
)

// ParamDef declares one numeric parameter: its NodeSpec.Parameters key, kind and optional extra expression-front-end check.
type ParamDef struct {
	Name  string
	Kind  ParamKind
	Check func(v float64) string // optional; a non-empty result is the error message
}

// StepFn advances an indicator by one observation. in holds one dedicated series per input, each already appended
// with the current valid tuple; the result is the indicator value at that observation (NaN during warmup).
type StepFn func(in []*ta.Series) float64

// BatchFn computes an indicator over whole contiguous valid tuples (vectorized override of the Step replay).
type BatchFn func(in [][]float64) []float64

// OpDef is the single declaration of an operator: contract (kind, arity, parameters, lookback), evaluation kernels
// (Bind for pointwise, Step/Batch for indicators and windows) and the expression front end (names, argument shape,
// help text). Compile resolves it once into the plan node; nothing compares operator names per bar.
type OpDef struct {
	Name   string
	Kind   OpKind
	Node   NodeKind // TS unless the operator is cross-sectional/group
	Family string
	Doc    string
	Arity  int
	// Params are the exact NodeSpec parameters the operator accepts; MinPeriod bounds ParamPeriod values.
	Params    []ParamDef
	MinPeriod int
	// Lookback returns the extra warmup and state retention over the dependencies; nil means period-1 / period.
	Lookback func(spec NodeSpec) (warmup, retention int)
	// Check validates parameter relations after the per-parameter checks (and, for non-indicators, replaces them).
	Check func(spec NodeSpec, count int) error
	// Bind resolves a pointwise operator into its row evaluator.
	Bind func(spec NodeSpec) func(inputs []Numeric) Numeric
	// Step resolves an indicator/window operator into its incremental kernel; Batch, when set, overrides the
	// default replay of Step with a vectorized kernel (banta/tav).
	Step  func(spec NodeSpec) StepFn
	Batch func(spec NodeSpec) BatchFn
	// PropagatesInvalid (window operators): an invalid input observation is reported as the result's validity
	// instead of Warmup. Dedicated reports that the operator needs a private input series (fed with every
	// observation) instead of the shared node history.
	PropagatesInvalid bool
	Dedicated         func(spec NodeSpec) bool
	// Expr declares how the expression front end names and lowers the operator; nil means Go-API only.
	Expr *ExprDef
}

// opRegistry holds every operator declaration; registration happens at init, lookups are concurrent.
var opRegistry = registry.New[string, OpDef]("factor.op")

// RegisterOp adds an operator to the registry. It is intended for init-time use
// and panics on duplicates or an incomplete declaration.
func RegisterOp(def OpDef) {
	if def.Name == "" || def.Kind == 0 {
		panic("factor: operator definition needs a name and kind")
	}
	switch def.Kind {
	case OpPointwise:
		if def.Bind == nil {
			panic(fmt.Sprintf("factor: pointwise operator %q needs Bind", def.Name))
		}
	case OpTechnical, OpWindow:
		if def.Step == nil {
			panic(fmt.Sprintf("factor: operator %q needs a Step kernel", def.Name))
		}
	}
	if def.Node == "" {
		def.Node = TS
		if def.Kind == OpCrossSection {
			def.Node = CS
		} else if def.Kind == OpGroup {
			def.Node = GROUP
		}
	}
	if def.Expr != nil {
		e := *def.Expr
		e.op, e.params, e.min = def.Name, def.Params, def.MinPeriod
		if e.Inputs == 0 && def.Arity > 0 {
			e.Inputs = def.Arity
		}
		def.Expr = &e
	}
	opRegistry.MustRegister(def.Name, def)
	if def.Expr != nil {
		for _, name := range def.Expr.Names {
			exprNames.MustRegister(name, def.Name)
		}
	}
}

// LookupOp resolves a registered operator by its NodeSpec.Operator name.
func LookupOp(name string) (OpDef, bool) { return opRegistry.Lookup(name) }

// Operators lists every registered operator name in sorted order.
func Operators() []string { return registry.Names(opRegistry) }

func pointwiseArity(operator string) (int, bool) {
	if def, ok := opRegistry.Lookup(operator); ok && def.Kind == OpPointwise {
		return def.Arity, true
	}
	return 0, false
}

// indicatorDef resolves an OpTechnical operator.
func indicatorDef(operator string) (OpDef, bool) {
	if def, ok := opRegistry.Lookup(operator); ok && def.Kind == OpTechnical {
		return def, true
	}
	return OpDef{}, false
}

// validateParams applies the declared per-parameter checks, exact parameter set and relation checks.
func (def *OpDef) validateParams(spec NodeSpec, count int) error {
	if len(spec.Parameters) != len(def.Params) {
		return fmt.Errorf("factor: %s requires exactly parameters %v", spec.Operator, paramNames(def.Params))
	}
	minPeriod := max(1, def.MinPeriod)
	for _, p := range def.Params {
		value, exists := spec.Parameters[p.Name]
		if !exists {
			return fmt.Errorf("factor: %s requires parameter %s", spec.Operator, p.Name)
		}
		switch p.Kind {
		case ParamNonNegative:
			if value < 0 {
				return fmt.Errorf("factor: %s must be nonnegative", p.Name)
			}
		case ParamUnitInterval:
			if value < 0 || value > 1 {
				return fmt.Errorf("factor: %s must be in [0,1]", p.Name)
			}
		case ParamPositive:
			if value <= 0 {
				return fmt.Errorf("factor: %s must be positive", p.Name)
			}
		case ParamPeriod:
			if value < float64(minPeriod) || value > MaxIndicatorPeriod || value != math.Trunc(value) {
				return fmt.Errorf("factor: %s must be an integer in [%d,%d]", p.Name, minPeriod, MaxIndicatorPeriod)
			}
		}
	}
	return nil
}

func paramNames(params []ParamDef) []string {
	names := make([]string, len(params))
	for i, p := range params {
		names[i] = p.Name
	}
	return names
}

// validateTechnical enforces an indicator's arity, capability and parameter contract.
func (def *OpDef) validateTechnical(spec NodeSpec, count int) error {
	if count != def.Arity {
		return fmt.Errorf("factor: %s requires %d dependencies", spec.Operator, def.Arity)
	}
	if !spec.Batch {
		return fmt.Errorf("factor: %s requires incremental and batch capability", spec.Operator)
	}
	if err := def.validateParams(spec, count); err != nil {
		return err
	}
	if _, exists := spec.Parameters["fast"]; exists && spec.Parameters["fast"] >= spec.Parameters["slow"] {
		if strings.HasPrefix(spec.Operator, "macd") {
			return fmt.Errorf("factor: MACD requires fast < slow")
		}
		return fmt.Errorf("factor: %s requires fast < slow", spec.Operator)
	}
	if _, exists := spec.Parameters["start"]; exists && spec.Parameters["max"] < spec.Parameters["start"] {
		return fmt.Errorf("factor: sar requires max >= start")
	}
	if def.Check != nil {
		return def.Check(spec, count)
	}
	return nil
}

// validateOther validates a pointwise, window, cross-sectional or group node against its declaration.
func (def *OpDef) validateOther(spec NodeSpec, count int) error {
	if def.Kind == OpPointwise && def.Arity >= 0 && count != def.Arity {
		return fmt.Errorf("factor: %s requires %d dependencies", spec.Operator, def.Arity)
	}
	if def.Check != nil {
		return def.Check(spec, count)
	}
	return noScalarParams(spec, count)
}

// lookback returns an indicator's extra warmup and retention over its dependencies, counted in valid input tuples
// on a gap-free input. Missing tuples can extend the elapsed warmup; they never advance new nodes.
func (def *OpDef) lookback(spec NodeSpec) (warmup, retention int) {
	if def.Lookback != nil {
		return def.Lookback(spec)
	}
	period := int(spec.Parameters["period"])
	return period - 1, period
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
	kindWindow // lag/return/ema/stddev: Step over the input node's retained history
	kindCrossSection
)

func (k nodeKind) isSide() bool { return k >= kindFinField && k <= kindFresh }

// bindNode resolves the evaluation strategy of n once, in the precedence the
// incremental evaluator applies: leaves first, then custom, then registered operators.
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
	def, ok := opRegistry.Lookup(op)
	if !ok {
		return
	}
	switch def.Kind {
	case OpPointwise:
		n.kind, n.bound = kindBound, def.Bind(n.spec)
	case OpTechnical:
		n.kind, n.step = kindTechnical, def.Step(n.spec)
		if def.Batch != nil {
			n.batch = def.Batch(n.spec)
		}
	case OpWindow:
		n.kind, n.step, n.propagate = kindWindow, def.Step(n.spec), def.PropagatesInvalid
		n.dedicated = def.Dedicated != nil && def.Dedicated(n.spec)
		if def.Batch != nil {
			n.batch = def.Batch(n.spec)
		}
	}
}
