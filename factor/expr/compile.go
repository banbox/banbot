package expr

import (
	"errors"
	"fmt"
	"github.com/banbox/banbot/stats"
	"maps"
	"sort"
	"strconv"
	"strings"
	"text/scanner"

	"github.com/banbox/banbot/factor"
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
	definitions map[string]*expression
	paths       map[string]string
	nodes       map[string]*factor.Node
	visiting    map[string]bool
	depth       int
	heights     map[*factor.Node]int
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
func Compile(spec Spec) (*factor.Plan, error) {
	outputs, err := CompileNodes(spec)
	if err != nil {
		return nil, err
	}
	return factor.Compile(outputs)
}

// CompileNodes validates and lowers Spec into named *factor.Node outputs before plan compilation.
func CompileNodes(spec Spec) (map[string]*factor.Node, error) {
	if spec.SchemaVersion != 1 {
		return nil, fmt.Errorf("schema_version: expected 1, got %d", spec.SchemaVersion)
	}
	if strings.TrimSpace(spec.TimeFrame) == "" {
		return nil, fmt.Errorf("timeframe: decision timeframe required")
	}
	if len(spec.Outputs) == 0 {
		return nil, fmt.Errorf("outputs: at least one output required")
	}
	if len(spec.Lets)+len(spec.Outputs) > maxDefinitions || len(spec.Bindings) > maxDefinitions || len(spec.Params) > maxDefinitions {
		return nil, fmt.Errorf("spec: declaration count exceeds %d", maxDefinitions)
	}
	for _, name := range names(spec.Bindings) {
		b := spec.Bindings[name]
		if !identifier(name) || name == "factor" || name == "param" || name == "label" || name == "ts" || name == "cs" || name == "group" || name == "mtf" || name == "ref" || reservedSideAlias(name) {
			return nil, fmt.Errorf("bindings.%s: invalid or reserved alias", name)
		}
		if strings.TrimSpace(b.Source) == "" || strings.TrimSpace(b.TimeFrame) == "" {
			return nil, fmt.Errorf("bindings.%s: source and timeframe required", name)
		}
		switch b.Sampling {
		case "", "source-events":
			if b.TimeFrame != spec.TimeFrame || b.MaxAgeMS != 0 {
				return nil, fmt.Errorf("bindings.%s: cross-timeframe data requires asof sampling and positive max_age_ms", name)
			}
		case "asof", "asof-latest":
			if b.MaxAgeMS <= 0 {
				return nil, fmt.Errorf("bindings.%s: asof requires positive max_age_ms", name)
			}
		default:
			return nil, fmt.Errorf("bindings.%s: unsupported sampling %q", name, b.Sampling)
		}
	}
	for _, name := range names(spec.Params) {
		if !identifier(name) || !stats.IsFinite(spec.Params[name]) {
			return nil, fmt.Errorf("params.%s: finite numeric parameter with valid name required", name)
		}
	}
	c := &compiler{spec: spec, definitions: map[string]*expression{}, paths: map[string]string{}, nodes: map[string]*factor.Node{}, visiting: map[string]bool{}, heights: map[*factor.Node]int{}}
	count, total := 0, 0
	for _, section := range []struct {
		name   string
		values map[string]string
	}{{"lets", spec.Lets}, {"outputs", spec.Outputs}} {
		for _, name := range names(section.values) {
			path := section.name + "." + name
			if !identifier(name) {
				return nil, fmt.Errorf("%s: valid factor name required", path)
			}
			if _, exists := c.definitions[name]; exists {
				return nil, fmt.Errorf("%s: duplicate factor name", path)
			}
			source := section.values[name]
			total += len(source)
			if total > maxTotalText {
				return nil, fmt.Errorf("%s: total expression text exceeds %d bytes", path, maxTotalText)
			}
			e, err := parse(path, source, &count)
			if err != nil {
				return nil, err
			}
			c.definitions[name], c.paths[name] = e, path
		}
	}
	// Lower and validate each definition separately so invalid unused nodes cannot
	// escape validation, while keeping them out of the final plan and subscriptions.
	for _, name := range names(c.definitions) {
		n, err := c.named(name)
		if err != nil {
			return nil, err
		}
		if _, err = factor.Compile(map[string]*factor.Node{name: n}); err != nil {
			return nil, c.error(c.paths[name], c.definitions[name], "%s", err)
		}
	}
	outputs := make(map[string]*factor.Node, len(spec.Outputs))
	for _, name := range names(spec.Outputs) {
		outputs[name] = c.nodes[name]
	}
	return outputs, nil
}
func (c *compiler) error(path string, e *expression, format string, args ...any) error {
	pos := scanner.Position{Line: 1, Column: 1}
	if e != nil {
		pos = e.pos
	}
	return fmt.Errorf("%s:%d:%d: %s", path, pos.Line, pos.Column, fmt.Sprintf(format, args...))
}
func (c *compiler) named(name string) (*factor.Node, error) {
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

func (c *compiler) height(n *factor.Node) int {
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

func (c *compiler) number(path string, e *expression) (float64, error) {
	if e == nil {
		return 0, c.error(path, e, "numeric constant or parameter required")
	}
	switch e.kind {
	case 'n':
		v, err := strconv.ParseFloat(e.text, 64)
		if err == nil && stats.IsFinite(v) {
			return v, nil
		}
	case 'u':
		v, err := c.number(path, e.args[0])
		if err != nil {
			return 0, err
		}
		if e.text == "-" {
			v = -v
		}
		return v, nil
	case 'r':
		if strings.HasPrefix(e.text, "param.") {
			v, ok := c.spec.Params[strings.TrimPrefix(e.text, "param.")]
			if ok {
				return v, nil
			}
			return 0, c.error(path, e, "unknown parameter %q", e.text)
		}
	}
	return 0, c.error(path, e, "finite numeric literal or param.name required")
}
func (c *compiler) field(path string, e *expression, alias, name string) (*factor.Node, error) {
	b, ok := c.spec.Bindings[alias]
	if !ok {
		return nil, c.error(path, e, "unknown binding %q", alias)
	}
	if name == "" {
		return nil, c.error(path, e, "field name must not be empty")
	}
	activeTF := c.currentTF()
	if b.Sampling == "asof" || b.Sampling == "asof-latest" {
		return factor.AsOfField(b.Source, name, b.TimeFrame, activeTF, b.MaxAgeMS), nil
	}
	tf := b.TimeFrame
	if c.tfOverride != "" {
		tf = activeTF
	}
	return factor.Field(b.Source, name, tf), nil
}
func (c *compiler) lower(path string, e *expression) (*factor.Node, error) {
	c.depth++
	defer func() { c.depth-- }()
	if c.depth > maxDepth {
		return nil, c.error(path, e, "expanded factor expression exceeds depth %d", maxDepth)
	}
	switch e.kind {
	case 'n':
		v, err := c.number(path, e)
		if err != nil {
			return nil, err
		}
		return factor.Constant(v, c.currentTF()), nil
	case 'r':
		if !strings.Contains(e.text, ".") && isDefaultKlineField(e.text) {
			if _, ok := c.spec.Bindings["kline"]; ok {
				return c.field(path, e, "kline", e.text)
			}
			if len(c.spec.Bindings) == 0 {
				return factor.Field("kline", e.text, c.currentTF()), nil
			}
			return nil, c.error(path, e, "%s shorthand requires a \"kline\" binding", e.text)
		}
		parts := strings.Split(e.text, ".")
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
				return nil, c.error(path, e, "unknown factor %q", parts[1])
			}
			return c.named(parts[1])
		case "param":
			v, err := c.number(path, e)
			if err != nil {
				return nil, err
			}
			return factor.Constant(v, c.currentTF()), nil
		default:
			return c.field(path, e, parts[0], parts[1])
		}
	case 'u':
		n, err := c.lower(path, e.args[0])
		if err != nil {
			return nil, err
		}
		if e.text == "-" {
			return factor.Neg(n), nil
		}
		return n, nil
	case '+', '-', '*', '/', '>', '<', tokGe, tokLe:
		a, err := c.lower(path, e.args[0])
		if err != nil {
			return nil, err
		}
		b, err := c.lower(path, e.args[1])
		if err != nil {
			return nil, err
		}
		switch e.kind {
		case '+':
			return factor.Add(a, b), nil
		case '-':
			return factor.Sub(a, b), nil
		case '*':
			return factor.Mul(a, b), nil
		case '/':
			return factor.Div(a, b), nil
		case '>':
			return factor.Gt(a, b), nil
		case '<':
			return factor.Lt(a, b), nil
		case tokGe:
			return factor.Ge(a, b), nil
		default:
			return factor.Le(a, b), nil
		}
	case 'c':
		return c.call(path, e)
	default:
		return nil, c.error(path, e, "string literals are only allowed in field(alias, name)")
	}
}

func (c *compiler) call(path string, e *expression) (*factor.Node, error) {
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
	switch e.text {
	case "field":
		if len(e.args) != 2 {
			return nil, c.error(path, e, "%s expects %d arguments, got %d", e.text, 2, len(e.args))
		}
		if e.args[0].kind != 's' || e.args[1].kind != 's' {
			return nil, c.error(path, e, "field expects two string literals")
		}
		return c.field(path, e, e.args[0].text, e.args[1].text)
	case "group.demean", "group.zscore":
		if len(e.args) != 3 {
			return nil, c.error(path, e, "%s expects %d arguments, got %d", e.text, 3, len(e.args))
		}
		a, err := c.lower(path, e.args[0])
		if err != nil {
			return nil, err
		}
		if e.args[1].kind != 's' || e.args[2].kind != 's' {
			return nil, c.error(path, e, "group source and field must be string literals")
		}
		field, err := c.field(path, e, e.args[1].text, e.args[2].text)
		if err != nil {
			return nil, err
		}
		if e.text == "group.demean" {
			return factor.GroupDemeanByField(a, field), nil
		}
		return factor.GroupZScoreByField(a, field), nil
	case "group.ols", "group.wls":
		minimum := 2
		if e.text == "group.wls" {
			minimum = 3
		}
		if len(e.args) < minimum {
			return nil, c.error(path, e, "neutralization requires exposures")
		}
		nodes := make([]*factor.Node, len(e.args))
		for i, arg := range e.args {
			var err error
			nodes[i], err = c.lower(path, arg)
			if err != nil {
				return nil, err
			}
		}
		if minimum == 3 {
			return factor.WeightedResidual(nodes[0], nodes[1], nodes[2:]...), nil
		}
		return factor.MultiResidual(nodes[0], nodes[1:]...), nil
	}
	return nil, c.error(path, e, "unknown function %q", e.text)
}

// operatorCall lowers a call to any operator that declares an expression form in the factor.OpDef registry:
// node arguments first (or the kline shorthand), then numeric parameters validated by the declared kinds.
func (c *compiler) operatorCall(path string, e *expression) (*factor.Node, bool, error) {
	def, ok := factor.LookupExpr(e.text)
	if !ok {
		return nil, false, nil
	}
	form := def.Expr
	shape := form.Shape(len(e.args))
	if !shape.UseDefaults && len(e.args) != shape.Expected {
		return nil, true, c.error(path, e, "%s expects %d arguments, got %d", e.text, shape.Expected, len(e.args))
	}
	var inputs []*factor.Node
	offset := shape.Inputs
	if shape.UseDefaults {
		var err error
		if inputs, err = c.resolveDefaultKlineFields(path, e, form.Defaults...); err != nil {
			return nil, true, err
		}
		offset = 0
	} else {
		inputs = make([]*factor.Node, shape.Inputs)
		for i := range inputs {
			n, err := c.lower(path, e.args[i])
			if err != nil {
				return nil, true, err
			}
			inputs[i] = n
		}
	}
	params := make([]float64, len(shape.Params))
	for i := range params {
		arg := e.args[offset+i]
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
		var ee *factor.ExprError
		if errors.As(err, &ee) {
			at := e
			if ee.Arg >= 0 && ee.Arg < len(e.args) {
				at = e.args[ee.Arg]
			}
			return nil, true, c.error(path, at, "%s", ee.Msg)
		}
		return nil, true, err
	}
	return n, true, nil
}

func (c *compiler) resolveDefaultKlineFields(path string, e *expression, fields ...string) ([]*factor.Node, error) {
	if _, ok := c.spec.Bindings["kline"]; !ok {
		return nil, c.error(path, e, "%s shorthand requires a \"kline\" binding or explicit field arguments", e.text)
	}
	nodes := make([]*factor.Node, len(fields))
	for i, name := range fields {
		n, err := c.field(path, e, "kline", name)
		if err != nil {
			return nil, err
		}
		nodes[i] = n
	}
	return nodes, nil
}
