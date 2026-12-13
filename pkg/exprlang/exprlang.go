// Package exprlang is the single front end of banbot's expression languages: one lexer, one
// precedence-climbing parser, one AST and the shared argument/constant checks. The derived-series
// compiler (package derive, scalar per-bar programs) and the factor compiler (factor/expr, DAG plans)
// both parse with it and lower the resulting tree with their own executor-specific catalogue.
//
// Grammar (lowest to highest precedence; all binary operators are left-associative except ^):
//
//	||   &&   == !=   < <= > >=   + -   * /   unary + - !   ^ (right-associative)
//
// Primaries are decimal numbers, "quoted strings", dotted names (a, a.b, ts.ema), calls name(args...),
// and the quoted reference "text".field. Which names, operators and reference shapes are meaningful is
// decided by the lowering side; the front end only guarantees the shape and the resource limits.
package exprlang

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Kind is the syntactic category of a Node.
type Kind uint8

const (
	Num    Kind = iota + 1 // decimal literal; Value holds it, Name its source text
	Str                    // "quoted string"; Name holds the unquoted value
	Ref                    // dotted name Name, or "quoted".Field when Quoted
	Unary                  // Op is "+", "-" or "!"; Args[0] is the operand
	Binary                 // Op is the operator; Args[0], Args[1] are the operands
	Call                   // Name is the (possibly dotted) callee; Args are the arguments
)

// Node is one AST node. Pos is the byte offset of the node's first token.
type Node struct {
	Kind   Kind
	Quoted bool // Ref written as "symbol".field
	Op     string
	Name   string
	Field  string
	Value  float64
	Pos    int
	Args   []*Node
}

// Parts splits a dotted Ref or Call name into its segments.
func (n *Node) Parts() []string { return strings.Split(n.Name, ".") }

// Error is a syntax or lowering error at a byte offset of the source text.
type Error struct {
	Offset int
	Msg    string
}

func (e *Error) Error() string { return fmt.Sprintf("byte %d: %s", e.Offset+1, e.Msg) }

// Errorf builds an Error positioned at n (offset 0 when n is nil).
func Errorf(n *Node, format string, args ...any) *Error {
	off := 0
	if n != nil {
		off = n.Pos
	}
	return &Error{off, fmt.Sprintf(format, args...)}
}

// Locate converts a byte offset into a 1-based line and rune column of src.
func Locate(src string, offset int) (line, col int) {
	offset = max(0, min(offset, len(src)))
	line = 1 + strings.Count(src[:offset], "\n")
	col = 1 + utf8.RuneCountInString(src[strings.LastIndexByte(src[:offset], '\n')+1:offset])
	return
}

// Limits bound one parse. Zero values disable the corresponding check.
type Limits struct {
	MaxBytes int // source length
	MaxNodes int // AST nodes, shared across parses through the nodes counter
	MaxDepth int // syntactic nesting
}

// Parse parses one expression. nodes, when non-nil, accumulates the AST node count across several
// expressions so that Limits.MaxNodes bounds a whole specification.
func Parse(src string, lim Limits, nodes *int) (*Node, error) {
	if lim.MaxBytes > 0 && len(src) > lim.MaxBytes {
		return nil, &Error{0, fmt.Sprintf("expression exceeds %d bytes", lim.MaxBytes)}
	}
	var local int
	if nodes == nil {
		nodes = &local
	}
	p := parser{src: src, rest: src, lim: lim, count: nodes}
	p.next()
	root := p.expression(1, 0)
	if p.err == nil && p.tok.kind != tEOF {
		p.fail(p.tok.pos, "unexpected trailing token %q", p.tok.text)
	}
	if p.err != nil {
		return nil, p.err
	}
	return root, nil
}

type tokKind uint8

const (
	tEOF tokKind = iota
	tIdent
	tNumber
	tString
	tOp // operators and punctuation; text identifies it
)

type token struct {
	kind tokKind
	text string
	pos  int
}

// Nodes and argument slices are carved from chunks whose size doubles up to a cap, so small expressions
// stay small and large ones need few allocations.
const (
	firstChunk = 8
	maxChunk   = 128
)

func nextChunk(used int) int { return min(max(firstChunk, used*2), maxChunk) }

type parser struct {
	src, rest string
	off       int
	tok       token
	lim       Limits
	count     *int
	err       *Error
	nodes     []Node
	args      []*Node
}

func (p *parser) fail(pos int, format string, args ...any) *Node {
	if p.err == nil {
		p.err = &Error{pos, fmt.Sprintf(format, args...)}
	}
	return nil
}

func digit(b byte) bool  { return b >= '0' && b <= '9' }
func letter(b byte) bool { return b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b == '_' }

// IsIdent reports whether s is a plain ASCII identifier.
func IsIdent(s string) bool {
	if s == "" || !letter(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		if !letter(s[i]) && !digit(s[i]) {
			return false
		}
	}
	return true
}

// identStart reports whether s begins with an identifier character: an ASCII letter, underscore or any
// Unicode letter (field names such as "收盘价" are legitimate custom columns).
func identStart(s string) bool {
	if s[0] < utf8.RuneSelf {
		return letter(s[0])
	}
	r, _ := utf8.DecodeRuneInString(s)
	return unicode.IsLetter(r)
}

// identLen returns the byte length of the identifier at the start of s (identStart(s) must hold).
func identLen(s string) int {
	n := 0
	for n < len(s) {
		if s[n] < utf8.RuneSelf {
			if !letter(s[n]) && !digit(s[n]) {
				break
			}
			n++
			continue
		}
		r, size := utf8.DecodeRuneInString(s[n:])
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			break
		}
		n += size
	}
	return n
}

func (p *parser) next() {
	s := strings.TrimLeft(p.rest, " \t\r\n")
	p.off += len(p.rest) - len(s)
	p.tok = token{pos: p.off}
	if s == "" {
		return
	}
	n, kind := 1, tOp
	switch {
	case identStart(s):
		kind = tIdent
		n = identLen(s)
	case digit(s[0]) || s[0] == '.' && len(s) > 1 && digit(s[1]):
		kind = tNumber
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
		kind = tString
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
				n = 2
			}
		} else if s[0] >= utf8.RuneSelf {
			_, n = utf8.DecodeRuneInString(s)
		}
	}
	p.tok.kind, p.tok.text = kind, s[:n]
	p.rest = s[n:]
	p.off += n
}

// precedence of binary operators; 0 means not a binary operator. Unary operators bind at 7, ^ at 8.
func precedence(op string) int {
	switch op {
	case "||":
		return 1
	case "&&":
		return 2
	case "==", "!=":
		return 3
	case ">", ">=", "<", "<=":
		return 4
	case "+", "-":
		return 5
	case "*", "/":
		return 6
	case "^":
		return 8
	}
	return 0
}

func (p *parser) newNode(n Node) *Node { return p.newNodeArgs(n, nil) }

func (p *parser) newNodeArgs(n Node, args []*Node) *Node {
	if p.err != nil {
		return nil
	}
	*p.count++
	if p.lim.MaxNodes > 0 && *p.count > p.lim.MaxNodes {
		return p.fail(n.Pos, "AST exceeds %d nodes", p.lim.MaxNodes)
	}
	if len(p.nodes) == cap(p.nodes) {
		p.nodes = make([]Node, 0, nextChunk(cap(p.nodes)))
	}
	p.nodes = append(p.nodes, n)
	out := &p.nodes[len(p.nodes)-1]
	out.Args = args
	return out
}

// pair returns a fresh two-element argument slice carved from a shared chunk.
func (p *parser) pair(a, b *Node) []*Node {
	if len(p.args)+2 > cap(p.args) {
		p.args = make([]*Node, 0, nextChunk(cap(p.args)))
	}
	i := len(p.args)
	p.args = append(p.args, a, b)
	return p.args[i : i+2 : i+2]
}

func (p *parser) single(a *Node) []*Node {
	if len(p.args)+1 > cap(p.args) {
		p.args = make([]*Node, 0, nextChunk(cap(p.args)))
	}
	i := len(p.args)
	p.args = append(p.args, a)
	return p.args[i : i+1 : i+1]
}

func (p *parser) deep(depth int) bool {
	if p.lim.MaxDepth > 0 && depth >= p.lim.MaxDepth {
		p.fail(p.tok.pos, "expression exceeds depth %d", p.lim.MaxDepth)
		return true
	}
	return false
}

func (p *parser) expression(minPrec, depth int) *Node {
	if p.deep(depth) {
		return nil
	}
	left := p.prefix(depth)
	for p.err == nil && p.tok.kind == tOp {
		op, pos := p.tok.text, p.tok.pos
		prec := precedence(op)
		if prec == 0 || prec < minPrec {
			break
		}
		p.next()
		nextPrec := prec + 1
		if op == "^" {
			nextPrec = prec
		}
		right := p.expression(nextPrec, depth+1)
		if p.err != nil {
			return nil
		}
		left = p.newNodeArgs(Node{Kind: Binary, Op: op, Pos: pos}, p.pair(left, right))
	}
	return left
}

func (p *parser) prefix(depth int) *Node {
	if p.err != nil {
		return nil
	}
	t := p.tok
	p.next()
	switch t.kind {
	case tNumber:
		v, err := strconv.ParseFloat(t.text, 64)
		if err != nil || math.IsInf(v, 0) || math.IsNaN(v) {
			return p.fail(t.pos, "invalid number %q", t.text)
		}
		return p.newNode(Node{Kind: Num, Name: t.text, Value: v, Pos: t.pos})
	case tString:
		name, err := strconv.Unquote(t.text)
		if err != nil {
			return p.fail(t.pos, "invalid string %s", t.text)
		}
		if p.tok.kind == tOp && p.tok.text == "." {
			p.next()
			field := p.tok
			if field.kind != tIdent {
				return p.fail(field.pos, "expected field name after \".\", got %q", field.text)
			}
			p.next()
			return p.newNode(Node{Kind: Ref, Quoted: true, Name: name, Field: field.text, Pos: t.pos})
		}
		return p.newNode(Node{Kind: Str, Name: name, Pos: t.pos})
	case tIdent:
		name := t.text
		end, tight := t.pos+len(t.text), true // tight: name is still the source slice (no blanks around dots)
		for p.tok.kind == tOp && p.tok.text == "." && p.err == nil {
			dot := p.tok.pos
			p.next()
			if p.tok.kind != tIdent {
				return p.fail(p.tok.pos, "expected name after dot, got %q", p.tok.text)
			}
			if tight && dot == end && p.tok.pos == dot+1 {
				name = p.src[t.pos : p.tok.pos+len(p.tok.text)]
			} else {
				tight = false
				name += "." + p.tok.text
			}
			end = p.tok.pos + len(p.tok.text)
			p.next()
		}
		if p.tok.kind == tOp && p.tok.text == "(" {
			return p.call(name, t.pos, depth)
		}
		return p.newNode(Node{Kind: Ref, Name: name, Pos: t.pos})
	case tOp:
		switch t.text {
		case "-", "+", "!":
			operand := p.expression(7, depth+1)
			if p.err != nil {
				return nil
			}
			return p.newNodeArgs(Node{Kind: Unary, Op: t.text, Pos: t.pos}, p.single(operand))
		case "(":
			e := p.expression(1, depth+1)
			if p.err == nil && !p.consume(")") {
				return nil
			}
			return e
		}
	}
	return p.fail(t.pos, "expected expression, got %q", t.text)
}

func (p *parser) consume(op string) bool {
	if p.err != nil {
		return false
	}
	if p.tok.kind != tOp || p.tok.text != op {
		text := p.tok.text
		if p.tok.kind == tEOF {
			text = "end of expression"
		}
		p.fail(p.tok.pos, "expected %q, got %q", op, text)
		return false
	}
	p.next()
	return true
}

func (p *parser) call(name string, pos, depth int) *Node {
	p.next() // "("
	var args []*Node
	if !(p.tok.kind == tOp && p.tok.text == ")") {
		for p.err == nil {
			args = append(args, p.expression(1, depth+1))
			if !(p.tok.kind == tOp && p.tok.text == ",") {
				break
			}
			p.next()
		}
	}
	if !p.consume(")") {
		return nil
	}
	return p.newNodeArgs(Node{Kind: Call, Name: name, Pos: pos}, args)
}

// ArgCount checks the number of call arguments against [min, max] and returns a located error.
func ArgCount(call *Node, min, max int) error {
	got := len(call.Args)
	if got >= min && got <= max {
		return nil
	}
	switch {
	case min == max:
		return Errorf(call, "%s expects %d arguments, got %d", call.Name, min, got)
	case max == math.MaxInt:
		return Errorf(call, "%s expects at least %d arguments, got %d", call.Name, min, got)
	}
	return Errorf(call, "%s expects %d to %d arguments, got %d", call.Name, min, max, got)
}

// Const folds a numeric constant expression made of literals, unary + and -, and the references that
// ref resolves (ref may be nil). It reports false for anything else.
func Const(n *Node, ref func(*Node) (float64, bool)) (float64, bool) {
	switch n.Kind {
	case Num:
		return n.Value, true
	case Unary:
		v, ok := Const(n.Args[0], ref)
		switch {
		case !ok:
		case n.Op == "-":
			return -v, true
		case n.Op == "+":
			return v, true
		}
	case Ref:
		if ref != nil && !n.Quoted {
			return ref(n)
		}
	}
	return 0, false
}

// ConstInt is Const restricted to integers in [lo, hi].
func ConstInt(n *Node, lo, hi int, ref func(*Node) (float64, bool)) (int, bool) {
	v, ok := Const(n, ref)
	if !ok || v < float64(lo) || v > float64(hi) || v != math.Trunc(v) {
		return 0, false
	}
	return int(v), true
}
