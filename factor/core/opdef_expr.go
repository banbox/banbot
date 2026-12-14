package fcore

import (
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/banbox/banbot/internal/registry"
)

// MaxExprWindow bounds the window arguments of the expression front end's window operators.
const MaxExprWindow = 10_000

// exprNames maps expression call names (including aliases) to the NodeSpec operator that owns them.
var exprNames = registry.New[string, string]("factor.expr")

// ExprError is a lowering error positioned at one call argument (Arg >= 0) or at the whole call (Arg < 0).
type ExprError struct {
	Arg int
	Msg string
}

func (e *ExprError) Error() string { return e.Msg }

// ExprDef declares how the expression front end names and lowers an operator. The call shape is
// "node inputs first, then numeric parameters"; when Defaults is set the node inputs may be omitted and are read
// from the "kline" binding fields it lists.
type ExprDef struct {
	// Names are the call names; Names[0] is canonical, the rest are aliases.
	Names []string
	// Inputs is the number of node arguments (defaults to the operator's Arity).
	Inputs int
	// Defaults are the kline fields used when only the numeric parameters are written.
	Defaults []string
	// Params returns the numeric parameters for a call with argc arguments; nil uses the operator's Params.
	Params func(argc int) []ParamDef
	// Build constructs the node. Errors should be *ExprError.
	Build func(in []*Node, p []float64) (*Node, error)
	// Signature overrides the generated help signature.
	Signature string

	op     string
	params []ParamDef
	min    int
}

// ExprShape is the resolved argument shape of one call.
type ExprShape struct {
	Inputs      int
	Params      []ParamDef
	UseDefaults bool
	Expected    int // argument count of the explicit (non-shorthand) form
	min         int
}

// Shape resolves the call shape for argc arguments.
func (d *ExprDef) Shape(argc int) ExprShape {
	params := d.params
	if d.Params != nil {
		params = d.Params(argc)
	}
	s := ExprShape{Inputs: d.Inputs, Params: params, Expected: d.Inputs + len(params), min: d.min}
	s.UseDefaults = len(d.Defaults) > 0 && argc == len(params)
	return s
}

// CheckParam validates numeric argument i of a call and returns the error message, or "" when valid.
func (s ExprShape) CheckParam(i int, v float64) string {
	p := s.Params[i]
	if p.Check != nil {
		if msg := p.Check(v); msg != "" {
			return msg
		}
	}
	switch p.Kind {
	case ParamNonNegative:
		if v < 0 {
			return "multiplier must be nonnegative"
		}
	case ParamPositive:
		if v <= 0 {
			return "parameter must be positive"
		}
	case ParamUnitInterval:
		if v < 0 || v > 1 {
			return "offset must be in [0,1]"
		}
	case ParamPeriod:
		minPeriod := max(1, s.min)
		if v < float64(minPeriod) || v > MaxIndicatorPeriod || v != math.Trunc(v) {
			return fmt.Sprintf("window must be an integer in [%d,%d]", minPeriod, MaxIndicatorPeriod)
		}
	}
	return ""
}

// LookupExpr resolves an expression call name to its operator declaration.
func LookupExpr(name string) (OpDef, bool) {
	op, ok := exprNames.Lookup(name)
	if !ok {
		return OpDef{}, false
	}
	return opRegistry.Lookup(op)
}

// RegisterExprForm registers the name of a call form the expression front end lowers itself (mtf/ref/fin/member/
// sector forms) so help and the name whitelist stay complete. The synthetic operator has no evaluator.
func RegisterExprForm(name, family, signature, doc string, aliases ...string) {
	exprForms.MustRegister(name, ExprHelp{Name: name, Aliases: aliases, Family: family, Signature: signature, Doc: doc, Inputs: -1})
}

var exprForms = registry.New[string, ExprHelp]("factor.exprform")

// ExprHelp is one generated help entry of the expression language.
type ExprHelp struct {
	Name      string
	Aliases   []string
	Family    string
	Signature string
	Doc       string
	// Inputs, ParamNames and ParamKinds are the structured call shape of an operator-declared function: the number
	// of series arguments and the numeric parameters (kind: period, non_negative, positive, unit_interval or number)
	// that follow them. Functions the front end lowers itself (mtf, ref, fin, member, group forms) carry only the
	// Signature text: Inputs is -1 and the parameter lists are nil. Every function returns a numeric series (a
	// condition is 1 or 0).
	Inputs     int
	ParamNames []string
	ParamKinds []string
}

// ExprCatalog returns the help entries of every expression function, sorted by family then name, generated from
// the operator registry and the registered front-end forms.
func ExprCatalog() []ExprHelp {
	var out []ExprHelp
	for _, name := range Operators() {
		def := opRegistry.Get(name)
		if def.Expr == nil {
			continue
		}
		e := def.Expr
		sig := e.Signature
		if sig == "" {
			sig = e.generatedSignature()
		}
		help := ExprHelp{Name: e.Names[0], Aliases: slices.Clone(e.Names[1:]), Family: def.Family, Signature: sig, Doc: def.Doc,
			Inputs: e.Inputs, ParamNames: []string{}, ParamKinds: []string{}}
		for _, p := range e.params {
			help.ParamNames = append(help.ParamNames, p.Name)
			help.ParamKinds = append(help.ParamKinds, p.Kind.exprName())
		}
		out = append(out, help)
	}
	for _, name := range registry.Names(exprForms) {
		out = append(out, exprForms.Get(name))
	}
	slices.SortFunc(out, func(a, b ExprHelp) int {
		if c := strings.Compare(a.Family, b.Family); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

// ExprNames returns every registered expression call name (aliases included), sorted.
func ExprNames() []string {
	names := registry.Names(exprNames)
	for _, form := range registry.Names(exprForms) {
		names = append(names, form)
		names = append(names, exprForms.Get(form).Aliases...)
	}
	slices.Sort(names)
	return names
}

func (d *ExprDef) generatedSignature() string {
	names := make([]string, len(d.params))
	for i, p := range d.params {
		names[i] = p.Name
	}
	params := strings.Join(names, ", ")
	if len(d.Defaults) > 0 {
		fields := strings.Join(d.Defaults, ", ")
		if params == "" {
			return d.Names[0] + "([" + fields + "])"
		}
		return d.Names[0] + "([" + fields + ",] " + params + ")"
	}
	inputs := make([]string, d.Inputs)
	for i := range inputs {
		inputs[i] = string(rune('a' + i))
		if d.Inputs == 1 {
			inputs[i] = "x"
		}
	}
	args := strings.Join(append(inputs, names...), ", ")
	return d.Names[0] + "(" + args + ")"
}

func (k ParamKind) exprName() string {
	switch k {
	case ParamPeriod:
		return "period"
	case ParamNonNegative:
		return "non_negative"
	case ParamPositive:
		return "positive"
	case ParamUnitInterval:
		return "unit_interval"
	}
	return "number"
}
