// Package derive compiles scalar expressions and evaluates them over aligned bars.
package derive

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
)

type FillPolicy uint8

const (
	FillFFill FillPolicy = iota
	FillSkip
)

type Spec struct {
	Name      string
	TimeFrame string
	Legs      map[string]Leg
	Outputs   []Output
	OHLC      bool
	Fill      FillPolicy
	MaxWaitMS int64
}

type Leg struct {
	Symbol   string
	Exchange string
	Market   string
	Field    string
}

type Output struct {
	Name string
	Expr string
}

const (
	maxExpression = 8192
	maxOutputs    = 64
	maxLegs       = 64
	maxNodes      = 4096
	maxDepth      = 96
	maxWindow     = 100000
	maxWindowSum  = 1000000
)

type instruction struct {
	Op     string
	code   opcode // resolved from Op by Program.add; never serialized
	Args   []int
	Number float64
	Input  int
	Window int
}

type input struct {
	Leg, Field int
}

type programLeg struct {
	Leg
	Fields []string
}

// Program is immutable after compilation and can create independent evaluators.
type Program struct {
	legs       []programLeg
	inputs     []input
	ops        []instruction
	names      []string
	results    []int
	ohlcInputs [][4]int
	ohlcEnd    int
	maxWindow  int
	lookback   int
}

func (p *Program) NumLegs() int          { return len(p.legs) }
func (p *Program) Leg(i int) Leg         { return p.legs[i].Leg }
func (p *Program) Fields(i int) []string { return slices.Clone(p.legs[i].Fields) }
func (p *Program) MaxWindow() int        { return p.maxWindow }
func (p *Program) Lookback() int         { return p.lookback }

// Identity uses resolved leg identities in program order. With no resolved
// identities it uses the declarations. Display names do not affect sharing.
func (p *Program) Identity(spec *Spec, resolved []Leg) (string, int32) {
	if resolved == nil {
		resolved = make([]Leg, p.NumLegs())
		for i := range resolved {
			resolved[i] = p.Leg(i)
		}
	}
	wire := struct {
		TF      string
		OHLC    bool
		Fill    FillPolicy
		Wait    int64
		Legs    []Leg
		Fields  [][]string
		Inputs  []input
		Ops     []instruction
		Names   []string
		Results []int
	}{strings.TrimSpace(spec.TimeFrame), spec.OHLC, spec.Fill, spec.MaxWaitMS, resolved, nil, p.inputs, p.ops, p.names, p.results}
	for _, leg := range p.legs {
		wire.Fields = append(wire.Fields, leg.Fields)
	}
	encoded, err := json.Marshal(wire)
	if err != nil {
		panic(err) // the compiler accepts only finite numeric literals
	}
	hash := sha256.Sum256(encoded)
	return hex.EncodeToString(hash[:]), int32(binary.BigEndian.Uint32(hash[:]) | 1<<31)
}

func Canonical(spec *Spec) (string, error) {
	p, err := Compile(spec)
	if err != nil {
		return "", err
	}
	id, _ := p.Identity(spec, nil)
	return id, nil
}

type compiler struct {
	program     *Program
	aliases     map[string]Leg
	legIndex    map[Leg]int
	outputIndex map[string]int
	outputNames map[string]bool
	interned    map[string]int
	windowSum   int
	ohlc        bool
}

func Compile(spec *Spec) (*Program, error) {
	if spec == nil || strings.TrimSpace(spec.TimeFrame) == "" || len(spec.Outputs) == 0 {
		return nil, fmt.Errorf("derived spec requires a timeframe and at least one output")
	}
	if spec.Fill > FillSkip || spec.MaxWaitMS < 0 || len(spec.Outputs) > maxOutputs || len(spec.Legs) > maxLegs {
		return nil, fmt.Errorf("invalid derived fill, wait, or number of legs/outputs")
	}
	p := &Program{}
	c := compiler{p, spec.Legs, make(map[Leg]int), make(map[string]int),
		make(map[string]bool), make(map[string]int), 0, spec.OHLC}
	for _, out := range spec.Outputs {
		_, function := functions[out.Name]
		_, alias := spec.Legs[out.Name]
		if !identifier(out.Name) || out.Name == "stale" || alias || function || c.outputNames[out.Name] ||
			spec.OHLC && (out.Name == "open" || out.Name == "high" || out.Name == "low" ||
				out.Name == "close" || out.Name == "volume") {
			return nil, fmt.Errorf("invalid, reserved or duplicate derived output %q", out.Name)
		}
		c.outputNames[out.Name] = true
	}
	for i, out := range spec.Outputs {
		if len(out.Expr) > maxExpression {
			return nil, fmt.Errorf("derived output %q exceeds expression size limit", out.Name)
		}
		parser := expressionParser{compiler: &c, remaining: out.Expr}
		parser.next()
		slot := parser.expression(1, 0)
		if parser.err == nil && parser.token.kind != "" {
			parser.fail("unexpected %q", parser.token.text)
		}
		if parser.err != nil {
			return nil, fmt.Errorf("derived output %q: %w", out.Name, parser.err)
		}
		p.results = append(p.results, slot)
		p.names = append(p.names, out.Name)
		c.outputIndex[out.Name] = slot
		if i == 0 && spec.OHLC {
			p.ohlcEnd = len(p.ops)
			for _, ref := range p.inputs {
				var fields [4]int
				for j, name := range [...]string{"open", "high", "low", "close"} {
					fields[j] = c.field(ref.Leg, name)
				}
				p.ohlcInputs = append(p.ohlcInputs, fields)
			}
			c.ohlc = false
		}
	}
	if p.NumLegs() == 0 {
		return nil, fmt.Errorf("derived spec requires at least one referenced leg")
	}
	lookbacks := make([]int, len(p.ops))
	for i, op := range p.ops {
		for _, arg := range op.Args {
			lookbacks[i] = max(lookbacks[i], lookbacks[arg])
		}
		lookbacks[i] += op.Window
		p.lookback = max(p.lookback, lookbacks[i])
	}
	return p, nil
}

func (c *compiler) field(leg int, name string) int {
	fields := c.program.legs[leg].Fields
	for i, field := range fields {
		if field == name {
			return i
		}
	}
	c.program.legs[leg].Fields = append(fields, name)
	return len(fields)
}

func (p *expressionParser) reference(name, field string, quoted bool) int {
	c := p.compiler
	if !quoted {
		if _, function := functions[name]; function {
			return p.fail("%q is a function name", name)
		}
		if c.outputNames[name] {
			slot, ok := c.outputIndex[name]
			if !ok || field != "" {
				return p.fail("invalid reference to output %q", name)
			}
			return slot
		}
	}
	if c.ohlc && field != "" {
		return p.fail("the first OHLC output cannot use explicit fields")
	}
	leg, ok := c.aliases[name]
	if !ok || quoted {
		leg = Leg{Symbol: name}
	}
	leg.Symbol = strings.TrimSpace(leg.Symbol)
	leg.Exchange = strings.TrimSpace(leg.Exchange)
	leg.Market = strings.TrimSpace(leg.Market)
	if leg.Symbol == "" {
		return p.fail("empty symbol for leg %q", name)
	}
	if field == "" {
		field = strings.TrimSpace(leg.Field)
		if field == "" || c.ohlc {
			field = "close"
		}
	}
	leg.Field = ""
	idx, ok := c.legIndex[leg]
	if !ok {
		idx = len(c.program.legs)
		if idx == maxLegs {
			return p.fail("too many legs")
		}
		c.legIndex[leg] = idx
		c.program.legs = append(c.program.legs, programLeg{Leg: leg})
	}
	ref := input{idx, c.field(idx, field)}
	for i, existing := range c.program.inputs {
		if existing == ref {
			return p.add(instruction{Op: "read", Input: i})
		}
	}
	i := len(c.program.inputs)
	c.program.inputs = append(c.program.inputs, ref)
	return p.add(instruction{Op: "read", Input: i})
}

type arity struct{ min, max, series int }

var functions = map[string]arity{
	"abs": {1, 1, 0}, "log": {1, 1, 0}, "exp": {1, 1, 0}, "sqrt": {1, 1, 0},
	"sign": {1, 1, 0}, "pow": {2, 2, 0}, "min": {1, maxNodes, 0}, "max": {1, maxNodes, 0},
	"mean": {1, maxNodes, 0}, "sum": {1, maxNodes, 0}, "clip": {3, 3, 0},
	"if": {3, 3, 0}, "nz": {2, 2, 0},
	"lag": {2, 2, 1}, "delta": {2, 2, 1}, "ret": {2, 2, 1}, "ma": {2, 2, 1},
	"ema": {2, 2, 1}, "std": {2, 2, 1}, "zscore": {2, 2, 1}, "highest": {2, 2, 1},
	"lowest": {2, 2, 1}, "tsum": {2, 2, 1}, "sum_n": {2, 2, 1},
	"corr": {3, 3, 2}, "beta": {3, 3, 2},
}

type token struct {
	kind, text string
	pos        int
}

type expressionParser struct {
	compiler  *compiler
	remaining string
	offset    int
	token     token
	err       error
}

func (p *expressionParser) fail(format string, args ...any) int {
	if p.err == nil {
		p.err = fmt.Errorf("byte %d: %s", p.token.pos+1, fmt.Sprintf(format, args...))
	}
	return 0
}

func digit(b byte) bool  { return b >= '0' && b <= '9' }
func letter(b byte) bool { return b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b == '_' }

func identifier(s string) bool {
	if len(s) == 0 || !letter(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		if !letter(s[i]) && !digit(s[i]) {
			return false
		}
	}
	return true
}

func (p *expressionParser) next() {
	s := strings.TrimLeft(p.remaining, " \t\r\n")
	p.offset += len(p.remaining) - len(s)
	p.token = token{pos: p.offset}
	if s == "" {
		return
	}
	n, kind := 1, s[:1]
	switch {
	case letter(s[0]):
		kind = "identifier"
		for n < len(s) && (letter(s[n]) || digit(s[n])) {
			n++
		}
	case digit(s[0]) || s[0] == '.' && len(s) > 1 && digit(s[1]):
		kind = "number"
		n = 0
		for n < len(s) && digit(s[n]) {
			n++
		}
		if n < len(s) && s[n] == '.' {
			n++
			for n < len(s) && digit(s[n]) {
				n++
			}
		}
		if n < len(s) && (s[n] == 'e' || s[n] == 'E') {
			n++
			if n < len(s) && (s[n] == '-' || s[n] == '+') {
				n++
			}
			for n < len(s) && digit(s[n]) {
				n++
			}
		}
	case s[0] == '"':
		kind = "symbol"
		for n < len(s) {
			ch := s[n]
			n++
			if ch == '"' {
				break
			}
			if ch == '\\' && n < len(s) {
				n++
			}
		}
	default:
		if len(s) > 1 {
			switch s[:2] {
			case ">=", "<=", "==", "!=", "&&", "||":
				n, kind = 2, s[:2]
			}
		}
	}
	p.token.kind, p.token.text = kind, s[:n]
	p.remaining = s[n:]
	p.offset += n
}

var precedence = map[string]int{
	"||": 1, "&&": 2, "==": 3, "!=": 3, ">": 4, ">=": 4, "<": 4, "<=": 4,
	"+": 5, "-": 5, "*": 6, "/": 6, "^": 8,
}

func (p *expressionParser) expression(minPrec, depth int) int {
	if depth >= maxDepth {
		return p.fail("expression nesting exceeds limit")
	}
	left := p.prefix(depth)
	for p.err == nil {
		op := p.token.kind
		prec := precedence[op]
		if prec < minPrec {
			break
		}
		p.next()
		nextPrec := prec + 1
		if op == "^" {
			nextPrec = prec
		}
		right := p.expression(nextPrec, depth+1)
		left = p.add(instruction{Op: op, Args: []int{left, right}})
	}
	return left
}

func (p *expressionParser) prefix(depth int) int {
	t := p.token
	p.next()
	switch t.kind {
	case "number":
		value, err := strconv.ParseFloat(t.text, 64)
		if err != nil {
			return p.fail("invalid number %q", t.text)
		}
		return p.add(instruction{Op: "number", Number: value})
	case "-", "!":
		op := t.kind
		if op == "-" {
			op = "neg"
		}
		return p.add(instruction{Op: op, Args: []int{p.expression(7, depth+1)}})
	case "(":
		slot := p.expression(1, depth+1)
		p.consume(")")
		return slot
	case "identifier", "symbol":
		if p.token.kind == "(" && t.kind == "identifier" {
			return p.call(t.text, depth)
		}
		name := t.text
		if t.kind == "symbol" {
			var err error
			name, err = strconv.Unquote(name)
			if err != nil {
				return p.fail("invalid quoted symbol %q", t.text)
			}
		}
		field := ""
		if p.token.kind == "." {
			p.next()
			field = p.token.text
			p.consume("identifier")
		}
		return p.reference(name, field, t.kind == "symbol")
	default:
		return p.fail("expected expression, got %q", t.text)
	}
}

func (p *expressionParser) consume(kind string) {
	if p.err == nil && p.token.kind != kind {
		p.fail("expected %q, got %q", kind, p.token.text)
		return
	}
	p.next()
}

func (p *expressionParser) call(name string, depth int) int {
	function, ok := functions[name]
	if !ok {
		return p.fail("unknown function %q", name)
	}
	p.next()
	var args []int
	if p.token.kind != ")" {
		for p.err == nil {
			args = append(args, p.expression(1, depth+1))
			if p.token.kind != "," {
				break
			}
			p.next()
		}
	}
	p.consume(")")
	if p.err != nil {
		return 0
	}
	if len(args) < function.min || len(args) > function.max {
		return p.fail("wrong number of arguments to %s", name)
	}
	window := 0
	if function.series > 0 {
		if p.compiler.ohlc {
			return p.fail("the first OHLC output cannot use rolling functions")
		}
		constant := p.compiler.program.ops[args[function.series]]
		if constant.code != opNumber || constant.Number < 1 || constant.Number > maxWindow ||
			math.Trunc(constant.Number) != constant.Number {
			return p.fail("%s window must be a constant integer from 1 to %d", name, maxWindow)
		}
		window = int(constant.Number)
		args = args[:function.series]
	}
	switch name {
	case "pow":
		name = "^"
	case "sum_n":
		name = "tsum"
	}
	return p.add(instruction{Op: name, Args: args, Window: window})
}

func (p *expressionParser) add(op instruction) int {
	if p.err != nil {
		return 0
	}
	c := p.compiler
	var key strings.Builder
	fmt.Fprintf(&key, "%s:%x:%d:%d", op.Op, math.Float64bits(op.Number), op.Input, op.Window)
	for _, arg := range op.Args {
		fmt.Fprintf(&key, ":%d", arg)
	}
	canonical := key.String()
	op.code = opcodeByName[op.Op]
	if op.code == opInvalid {
		return p.fail("unknown operation %q", op.Op)
	}
	if i, ok := c.interned[canonical]; ok {
		return i
	}
	i := len(c.program.ops)
	c.windowSum += op.Window
	if i == maxNodes || c.windowSum > maxWindowSum {
		return p.fail("compiled expression exceeds resource limits")
	}
	c.interned[canonical] = i
	c.program.maxWindow = max(c.program.maxWindow, op.Window)
	c.program.ops = append(c.program.ops, op)
	return i
}
