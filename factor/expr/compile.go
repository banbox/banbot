package expr

import (
	"errors"
	"fmt"
	"maps"
	"sort"
	"strings"

	"github.com/banbox/banbot/pkg/exprlang"
	"github.com/banbox/banbot/pkg/stats"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/research"
)

type Binding struct {
	Source    string `json:"source" yaml:"source"`
	TimeFrame string `json:"timeframe" yaml:"timeframe"`
	Sampling  string `json:"sampling" yaml:"sampling"`
	MaxAgeMS  int64  `json:"max_age_ms" yaml:"max_age_ms"`
}
type Spec struct {
	SchemaVersion int                `json:"schema_version" yaml:"schema_version"`
	TimeFrame     string             `json:"timeframe" yaml:"timeframe"`
	Bindings      map[string]Binding `json:"bindings" yaml:"bindings"`
	Params        map[string]float64 `json:"params" yaml:"params"`
	Lets          map[string]string  `json:"lets" yaml:"lets"`
	Outputs       map[string]string  `json:"outputs" yaml:"outputs"`
	Combine       research.ComboSpec `json:"combine" yaml:"combine"`
}

// CloneSpec copies configuration maps and combination columns independently.
func CloneSpec(s Spec) Spec {
	s.Bindings = maps.Clone(s.Bindings)
	s.Params = maps.Clone(s.Params)
	s.Lets = maps.Clone(s.Lets)
	s.Outputs = maps.Clone(s.Outputs)
	s.Combine = research.CloneComboSpec(s.Combine)
	return s
}

type compiler struct {
	spec        Spec
	definitions map[string]*exprlang.Node
	paths       map[string]string
	sources     map[string]string // definition path -> source text, for error positions
	nodes       map[string]*fcore.Node
	visiting    map[string]bool
	depth       int
	heights     map[*fcore.Node]int
	tfOverride  string
}

func names[V any](items map[string]V) []string {
	result := make([]string, 0, len(items))
	for name := range items {
		result = append(result, name)
	}
	sort.Strings(result)
	return result
}
func identifier(name string) bool {
	if name == "" {
		return false
	}
	for i, r := range name {
		if !(r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || i > 0 && r >= '0' && r <= '9') {
			return false
		}
	}
	return true
}

// Compile validates every declaration, including unused lets. Only dependencies
// reachable from Outputs are retained in the resulting execution plan.
func Compile(spec Spec) (*fcore.Plan, error) {
	outputs, err := CompileNodes(spec)
	if err != nil {
		return nil, err
	}
	return fcore.Compile(outputs)
}

// CompileNodes validates and lowers Spec into named *factor.Node outputs before plan compilation.
func CompileNodes(spec Spec) (map[string]*fcore.Node, error) {
	_, outputs, err := compileSpec(spec)
	return outputs, err
}

// compileSpec is CompileNodes that also returns the compiler, whose parsed definitions Diagnose inspects.
func compileSpec(spec Spec) (*compiler, map[string]*fcore.Node, error) {
	if spec.SchemaVersion != 1 {
		return nil, nil, fmt.Errorf("schema_version: expected 1, got %d", spec.SchemaVersion)
	}
	if strings.TrimSpace(spec.TimeFrame) == "" {
		return nil, nil, fmt.Errorf("timeframe: decision timeframe required")
	}
	if len(spec.Outputs) == 0 {
		return nil, nil, fmt.Errorf("outputs: at least one output required")
	}
	if len(spec.Lets)+len(spec.Outputs) > maxDefinitions || len(spec.Bindings) > maxDefinitions || len(spec.Params) > maxDefinitions {
		return nil, nil, fmt.Errorf("spec: declaration count exceeds %d", maxDefinitions)
	}
	for _, name := range names(spec.Bindings) {
		b := spec.Bindings[name]
		if !identifier(name) || name == "factor" || name == "param" || name == "label" || name == "ts" || name == "cs" || name == "group" || name == "mtf" || name == "ref" || reservedSideAlias(name) {
			return nil, nil, fmt.Errorf("bindings.%s: invalid or reserved alias", name)
		}
		if strings.TrimSpace(b.Source) == "" || strings.TrimSpace(b.TimeFrame) == "" {
			return nil, nil, fmt.Errorf("bindings.%s: source and timeframe required", name)
		}
		switch b.Sampling {
		case "", "source-events":
			if b.TimeFrame != spec.TimeFrame || b.MaxAgeMS != 0 {
				return nil, nil, fmt.Errorf("bindings.%s: cross-timeframe data requires asof sampling and positive max_age_ms", name)
			}
		case "asof", "asof-latest":
			if b.MaxAgeMS <= 0 {
				return nil, nil, fmt.Errorf("bindings.%s: asof requires positive max_age_ms", name)
			}
		default:
			return nil, nil, fmt.Errorf("bindings.%s: unsupported sampling %q", name, b.Sampling)
		}
	}
	for _, name := range names(spec.Params) {
		if !identifier(name) || !stats.IsFinite(spec.Params[name]) {
			return nil, nil, fmt.Errorf("params.%s: finite numeric parameter with valid name required", name)
		}
	}
	c := &compiler{spec: spec, definitions: map[string]*exprlang.Node{}, paths: map[string]string{}, sources: map[string]string{}, nodes: map[string]*fcore.Node{}, visiting: map[string]bool{}, heights: map[*fcore.Node]int{}}
	count, total := 0, 0
	for _, section := range []struct {
		name   string
		values map[string]string
	}{{"lets", spec.Lets}, {"outputs", spec.Outputs}} {
		for _, name := range names(section.values) {
			path := section.name + "." + name
			if !identifier(name) {
				return nil, nil, fmt.Errorf("%s: valid factor name required", path)
			}
			if _, exists := c.definitions[name]; exists {
				return nil, nil, fmt.Errorf("%s: duplicate factor name", path)
			}
			source := section.values[name]
			total += len(source)
			if total > maxTotalText {
				return nil, nil, fmt.Errorf("%s: total expression text exceeds %d bytes", path, maxTotalText)
			}
			e, err := parse(path, source, &count)
			if err != nil {
				return nil, nil, err
			}
			c.definitions[name], c.paths[name], c.sources[path] = e, path, source
		}
	}
	// Lower and validate each definition separately so invalid unused nodes cannot
	// escape validation, while keeping them out of the final plan and subscriptions.
	for _, name := range names(c.definitions) {
		n, err := c.named(name)
		if err != nil {
			return nil, nil, err
		}
		if _, err = fcore.Compile(map[string]*fcore.Node{name: n}); err != nil {
			return nil, nil, c.error(c.paths[name], c.definitions[name], "%s", err)
		}
	}
	outputs := make(map[string]*fcore.Node, len(spec.Outputs))
	for _, name := range names(spec.Outputs) {
		outputs[name] = c.nodes[name]
	}
	return c, outputs, nil
}
func (c *compiler) error(path string, e *exprlang.Node, format string, args ...any) error {
	return c.errorCode("", path, e, format, args...)
}

// errorCode is error with an explicit Diagnostic code; "" derives it from the message (arity or invalid).
func (c *compiler) errorCode(code, path string, e *exprlang.Node, format string, args ...any) error {
	line, col := 1, 1
	if e != nil {
		line, col = exprlang.Locate(c.sources[path], e.Pos)
	}
	msg := fmt.Sprintf(format, args...)
	if code == "" {
		code = CodeInvalid
		if strings.Contains(msg, " expects ") && strings.Contains(msg, "argument") {
			code = CodeArity
		}
	}
	return &Diagnostic{Severity: SeverityError, Code: code, Path: path, Line: line, Column: col, Message: msg}
}
func (c *compiler) named(name string) (*fcore.Node, error) {
	key := c.scopedFactorKey(name)
	if c.visiting[key] {
		return nil, c.error(c.paths[name], c.definitions[name], "cyclic factor reference %q", name)
	}
	if n := c.nodes[key]; n != nil {
		return n, nil
	}
	e, ok := c.definitions[name]
	if !ok {
		return nil, fmt.Errorf("unknown factor %q", name)
	}
	c.visiting[key] = true
	n, err := c.lower(c.paths[name], e)
	delete(c.visiting, key)
	if err == nil && c.height(n) > maxDepth {
		return nil, c.error(c.paths[name], e, "expanded factor DAG exceeds depth %d", maxDepth)
	}
	if err == nil {
		c.nodes[key] = n
	}
	return n, err
}

func (c *compiler) height(n *fcore.Node) int {
	if depth, ok := c.heights[n]; ok {
		return depth
	}
	depth := 1
	for _, input := range n.Inputs {
		depth = max(depth, 1+c.height(input))
	}
	c.heights[n] = depth
	return depth
}

func (c *compiler) number(path string, e *exprlang.Node) (float64, error) {
	if e == nil {
		return 0, c.error(path, e, "numeric constant or parameter required")
	}
	var unknown *exprlang.Node
	v, ok := exprlang.Const(e, func(r *exprlang.Node) (float64, bool) {
		name, isParam := strings.CutPrefix(r.Name, "param.")
		if !isParam {
			return 0, false
		}
		value, ok := c.spec.Params[name]
		if !ok {
			unknown = r
		}
		return value, ok
	})
	if ok && stats.IsFinite(v) {
		return v, nil
	}
	if unknown != nil {
		return 0, c.errorCode(CodeUnknownParam, path, unknown, "unknown parameter %q", unknown.Name)
	}
	return 0, c.error(path, e, "finite numeric literal or param.name required")
}
func (c *compiler) field(path string, e *exprlang.Node, alias, name string) (*fcore.Node, error) {
	b, ok := c.spec.Bindings[alias]
	if !ok {
		return nil, c.errorCode(CodeUnknownBinding, path, e, "unknown binding %q", alias)
	}
	if name == "" {
		return nil, c.error(path, e, "field name must not be empty")
	}
	activeTF := c.currentTF()
	if b.Sampling == "asof" || b.Sampling == "asof-latest" {
		return fcore.AsOfField(b.Source, name, b.TimeFrame, activeTF, b.MaxAgeMS), nil
	}
	tf := b.TimeFrame
	if c.tfOverride != "" {
		tf = activeTF
	}
	return fcore.Field(b.Source, name, tf), nil
}
func (c *compiler) lower(path string, e *exprlang.Node) (*fcore.Node, error) {
	c.depth++
	defer func() { c.depth-- }()
	if c.depth > maxDepth {
		return nil, c.error(path, e, "expanded factor expression exceeds depth %d", maxDepth)
	}
	switch e.Kind {
	case exprlang.Num:
		v, err := c.number(path, e)
		if err != nil {
			return nil, err
		}
		return fcore.Constant(v, c.currentTF()), nil
	case exprlang.Ref:
		if e.Quoted {
			return nil, c.error(path, e, "quoted symbols are only available in derived series expressions")
		}
		return c.reference(path, e)
	case exprlang.Unary:
		switch e.Op {
		case "!":
			return nil, c.error(path, e, "operator ! is not supported in factor expressions")
		}
		n, err := c.lower(path, e.Args[0])
		if err != nil {
			return nil, err
		}
		if e.Op == "-" {
			return fcore.Neg(n), nil
		}
		return n, nil
	case exprlang.Binary:
		build, ok := binaryBuilders[e.Op]
		if !ok {
			return nil, c.error(path, e, "operator %s is not supported in factor expressions", e.Op)
		}
		a, err := c.lower(path, e.Args[0])
		if err != nil {
			return nil, err
		}
		b, err := c.lower(path, e.Args[1])
		if err != nil {
			return nil, err
		}
		return build(a, b), nil
	case exprlang.Call:
		return c.call(path, e)
	default:
		return nil, c.error(path, e, "string literals are only allowed in field(alias, name)")
	}
}

// binaryBuilders lowers the binary operators the factor language supports; the front end parses more
// (^, ==, !=, &&, ||), which only the derived-series language implements.
var binaryBuilders = map[string]func(a, b *fcore.Node) *fcore.Node{
	"+": fcore.Add, "-": fcore.Sub, "*": fcore.Mul, "/": fcore.Div,
	">": fcore.Gt, "<": fcore.Lt, ">=": fcore.Ge, "<=": fcore.Le,
}

func (c *compiler) reference(path string, e *exprlang.Node) (*fcore.Node, error) {
	if !strings.Contains(e.Name, ".") && isDefaultKlineField(e.Name) {
		if _, ok := c.spec.Bindings["kline"]; ok {
			return c.field(path, e, "kline", e.Name)
		}
		if len(c.spec.Bindings) == 0 {
			return fcore.Field("kline", e.Name, c.currentTF()), nil
		}
		return nil, c.error(path, e, "%s shorthand requires a \"kline\" binding", e.Name)
	}
	parts := strings.Split(e.Name, ".")
	if leaf, isFin, problem := finReference(parts); isFin {
		if problem != "" {
			return nil, c.error(path, e, "%s", problem)
		}
		return c.finNode(path, e, leaf, "", 0)
	}
	if len(parts) != 2 {
		return nil, c.error(path, e, "expected alias.field, factor.name or param.name")
	}
	switch parts[0] {
	case "label":
		return nil, c.error(path, e, "inference cannot reference label namespace")
	case "factor":
		if _, ok := c.definitions[parts[1]]; !ok {
			return nil, c.errorCode(CodeUnknownFactor, path, e, "unknown factor %q", parts[1])
		}
		return c.named(parts[1])
	case "param":
		v, err := c.number(path, e)
		if err != nil {
			return nil, err
		}
		return fcore.Constant(v, c.currentTF()), nil
	default:
		return c.field(path, e, parts[0], parts[1])
	}
}

func (c *compiler) call(path string, e *exprlang.Node) (*fcore.Node, error) {
	if n, handled, err := c.mtfOrRefCall(path, e); handled {
		return n, err
	}
	if n, handled, err := c.sideCall(path, e); handled {
		return n, err
	}
	if n, handled, err := c.sectorOrQuantileCall(path, e); handled {
		return n, err
	}
	if n, handled, err := c.operatorCall(path, e); handled {
		return n, err
	}
	switch e.Name {
	case "field":
		if len(e.Args) != 2 {
			return nil, c.error(path, e, "%s expects %d arguments, got %d", e.Name, 2, len(e.Args))
		}
		if e.Args[0].Kind != exprlang.Str || e.Args[1].Kind != exprlang.Str {
			return nil, c.error(path, e, "field expects two string literals")
		}
		return c.field(path, e, e.Args[0].Name, e.Args[1].Name)
	case "group.demean", "group.zscore":
		if len(e.Args) != 3 {
			return nil, c.error(path, e, "%s expects %d arguments, got %d", e.Name, 3, len(e.Args))
		}
		a, err := c.lower(path, e.Args[0])
		if err != nil {
			return nil, err
		}
		if e.Args[1].Kind != exprlang.Str || e.Args[2].Kind != exprlang.Str {
			return nil, c.error(path, e, "group source and field must be string literals")
		}
		field, err := c.field(path, e, e.Args[1].Name, e.Args[2].Name)
		if err != nil {
			return nil, err
		}
		if e.Name == "group.demean" {
			return fcore.GroupDemeanByField(a, field), nil
		}
		return fcore.GroupZScoreByField(a, field), nil
	case "group.ols", "group.wls":
		minimum := 2
		if e.Name == "group.wls" {
			minimum = 3
		}
		if len(e.Args) < minimum {
			return nil, c.error(path, e, "neutralization requires exposures")
		}
		nodes := make([]*fcore.Node, len(e.Args))
		for i, arg := range e.Args {
			var err error
			nodes[i], err = c.lower(path, arg)
			if err != nil {
				return nil, err
			}
		}
		if minimum == 3 {
			return fcore.WeightedResidual(nodes[0], nodes[1], nodes[2:]...), nil
		}
		return fcore.MultiResidual(nodes[0], nodes[1:]...), nil
	}
	return nil, c.errorCode(CodeUnknownFunction, path, e, "unknown function %q", e.Name)
}

// operatorCall lowers a call to any operator that declares an expression form in the factor.OpDef registry:
// node arguments first (or the kline shorthand), then numeric parameters validated by the declared kinds.
func (c *compiler) operatorCall(path string, e *exprlang.Node) (*fcore.Node, bool, error) {
	def, ok := fcore.LookupExpr(e.Name)
	if !ok {
		return nil, false, nil
	}
	form := def.Expr
	shape := form.Shape(len(e.Args))
	if !shape.UseDefaults && len(e.Args) != shape.Expected {
		return nil, true, c.error(path, e, "%s expects %d arguments, got %d", e.Name, shape.Expected, len(e.Args))
	}
	var inputs []*fcore.Node
	offset := shape.Inputs
	if shape.UseDefaults {
		var err error
		if inputs, err = c.resolveDefaultKlineFields(path, e, form.Defaults...); err != nil {
			return nil, true, err
		}
		offset = 0
	} else {
		inputs = make([]*fcore.Node, shape.Inputs)
		for i := range inputs {
			n, err := c.lower(path, e.Args[i])
			if err != nil {
				return nil, true, err
			}
			inputs[i] = n
		}
	}
	params := make([]float64, len(shape.Params))
	for i := range params {
		arg := e.Args[offset+i]
		value, err := c.number(path, arg)
		if err != nil {
			return nil, true, err
		}
		if msg := shape.CheckParam(i, value); msg != "" {
			return nil, true, c.error(path, arg, "%s", msg)
		}
		params[i] = value
	}
	n, err := form.Build(inputs, params)
	if err != nil {
		var ee *fcore.ExprError
		if errors.As(err, &ee) {
			at := e
			if ee.Arg >= 0 && ee.Arg < len(e.Args) {
				at = e.Args[ee.Arg]
			}
			return nil, true, c.error(path, at, "%s", ee.Msg)
		}
		return nil, true, err
	}
	return n, true, nil
}

func (c *compiler) resolveDefaultKlineFields(path string, e *exprlang.Node, fields ...string) ([]*fcore.Node, error) {
	if _, ok := c.spec.Bindings["kline"]; !ok {
		return nil, c.error(path, e, "%s shorthand requires a \"kline\" binding or explicit field arguments", e.Name)
	}
	nodes := make([]*fcore.Node, len(fields))
	for i, name := range fields {
		n, err := c.field(path, e, "kline", name)
		if err != nil {
			return nil, err
		}
		nodes[i] = n
	}
	return nodes, nil
}
