// Package derive compiles scalar expressions and evaluates them over aligned bars. Source text is parsed by
// the shared front end (pkg/exprlang); this package owns the leg/field reference rules, the scalar function
// catalogue (strict NaN propagation, full-window rolling statistics) and the per-bar evaluator.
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

	"github.com/banbox/banbot/pkg/exprlang"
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
	interned    map[opKey]int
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
		make(map[string]bool), make(map[opKey]int), 0, spec.OHLC}
	for _, out := range spec.Outputs {
		_, function := functions[out.Name]
		_, alias := spec.Legs[out.Name]
		if !exprlang.IsIdent(out.Name) || out.Name == "stale" || alias || function || c.outputNames[out.Name] ||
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
		tree, err := exprlang.Parse(out.Expr, exprlang.Limits{MaxBytes: maxExpression, MaxNodes: maxExpression, MaxDepth: maxDepth}, nil)
		var slot int
		if err == nil {
			slot, err = c.lower(tree)
		}
		if err != nil {
			return nil, fmt.Errorf("derived output %q: %w", out.Name, err)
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

func (c *compiler) reference(n *exprlang.Node, name, field string, quoted bool) (int, error) {
	if !quoted {
		if _, function := functions[name]; function {
			return 0, exprlang.Errorf(n, "%q is a function name", name)
		}
		if c.outputNames[name] {
			slot, ok := c.outputIndex[name]
			if !ok || field != "" {
				return 0, exprlang.Errorf(n, "invalid reference to output %q", name)
			}
			return slot, nil
		}
	}
	if c.ohlc && field != "" {
		return 0, exprlang.Errorf(n, "the first OHLC output cannot use explicit fields")
	}
	leg, ok := c.aliases[name]
	if !ok || quoted {
		leg = Leg{Symbol: name}
	}
	leg.Symbol = strings.TrimSpace(leg.Symbol)
	leg.Exchange = strings.TrimSpace(leg.Exchange)
	leg.Market = strings.TrimSpace(leg.Market)
	if leg.Symbol == "" {
		return 0, exprlang.Errorf(n, "empty symbol for leg %q", name)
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
			return 0, exprlang.Errorf(n, "too many legs")
		}
		c.legIndex[leg] = idx
		c.program.legs = append(c.program.legs, programLeg{Leg: leg})
	}
	ref := input{idx, c.field(idx, field)}
	i := slices.Index(c.program.inputs, ref)
	if i < 0 {
		i = len(c.program.inputs)
		c.program.inputs = append(c.program.inputs, ref)
	}
	return c.add(n, instruction{Op: "read", Input: i})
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

// lower compiles one AST node (operands first) and returns the slot holding its value.
func (c *compiler) lower(n *exprlang.Node) (int, error) {
	switch n.Kind {
	case exprlang.Num:
		return c.add(n, instruction{Op: "number", Number: n.Value})
	case exprlang.Str:
		return c.reference(n, n.Name, "", true)
	case exprlang.Ref:
		if n.Quoted {
			return c.reference(n, n.Name, n.Field, true)
		}
		name, field, _ := strings.Cut(n.Name, ".")
		if strings.Contains(field, ".") {
			return 0, exprlang.Errorf(n, "invalid reference %q: expected name or name.field", n.Name)
		}
		return c.reference(n, name, field, false)
	case exprlang.Unary:
		slot, err := c.lower(n.Args[0])
		switch {
		case err != nil || n.Op == "+":
			return slot, err
		case n.Op == "-":
			return c.add(n, instruction{Op: "neg", Args: []int{slot}})
		}
		return c.add(n, instruction{Op: n.Op, Args: []int{slot}})
	case exprlang.Binary:
		args := make([]int, 2)
		for i, operand := range n.Args {
			slot, err := c.lower(operand)
			if err != nil {
				return 0, err
			}
			args[i] = slot
		}
		return c.add(n, instruction{Op: n.Op, Args: args})
	default:
		return c.call(n)
	}
}

func (c *compiler) call(n *exprlang.Node) (int, error) {
	function, ok := functions[n.Name]
	if !ok {
		return 0, exprlang.Errorf(n, "unknown function %q", n.Name)
	}
	if err := exprlang.ArgCount(n, function.min, function.max); err != nil {
		return 0, err
	}
	// the trailing window argument of a rolling function is a compile-time constant, not an operand
	operands, window := n.Args, 0
	if function.series > 0 {
		if c.ohlc {
			return 0, exprlang.Errorf(n, "the first OHLC output cannot use rolling functions")
		}
		w, ok := exprlang.ConstInt(n.Args[function.series], 1, maxWindow, nil)
		if !ok {
			return 0, exprlang.Errorf(n.Args[function.series], "%s window must be a constant integer from 1 to %d", n.Name, maxWindow)
		}
		operands, window = n.Args[:function.series], w
	}
	args := make([]int, len(operands))
	for i, operand := range operands {
		slot, err := c.lower(operand)
		if err != nil {
			return 0, err
		}
		args[i] = slot
	}
	if function.series > 0 {
		// The window literal stays a number op of the program (never an operand): ops are part of the
		// program identity, which names the stored series.
		if _, err := c.lower(n.Args[function.series]); err != nil {
			return 0, err
		}
	}
	name := n.Name
	switch name {
	case "pow":
		name = "^"
	case "sum_n":
		name = "tsum"
	}
	return c.add(n, instruction{Op: name, Args: args, Window: window})
}

// opKey is the CSE identity of an instruction; arguments beyond the third (variadic min/max/mean/sum)
// are folded into rest.
type opKey struct {
	code          opcode
	num           uint64
	input, window int
	n             int
	a             [3]int
	rest          string
}

func keyOf(op *instruction) opKey {
	k := opKey{code: op.code, num: math.Float64bits(op.Number), input: op.Input, window: op.Window, n: len(op.Args)}
	copy(k.a[:], op.Args)
	if len(op.Args) > len(k.a) {
		var rest []byte
		for _, arg := range op.Args[len(k.a):] {
			rest = strconv.AppendInt(append(rest, ':'), int64(arg), 10)
		}
		k.rest = string(rest)
	}
	return k
}

func (c *compiler) add(at *exprlang.Node, op instruction) (int, error) {
	op.code = opcodeByName[op.Op]
	if op.code == opInvalid {
		return 0, exprlang.Errorf(at, "unknown operation %q", op.Op)
	}
	key := keyOf(&op)
	if i, ok := c.interned[key]; ok {
		return i, nil
	}
	i := len(c.program.ops)
	c.windowSum += op.Window
	if i == maxNodes || c.windowSum > maxWindowSum {
		return 0, exprlang.Errorf(at, "compiled expression exceeds resource limits")
	}
	c.interned[key] = i
	c.program.maxWindow = max(c.program.maxWindow, op.Window)
	c.program.ops = append(c.program.ops, op)
	return i, nil
}
