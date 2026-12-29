package cite

import (
	"math"
	"strings"
)

const maxOperands = 16

// derive marks results of calculations the answer writes out, such as "1,250 - 1,000 = 250" or
// "(120 - 100) / 100 = 20%". Every claimed operand must itself be traced and at least one must come from the
// data, so that a calculation cannot vouch for invented inputs.
func derive(answer string, ns []number, res []result) {
	for i := 0; i+1 < len(ns); i++ {
		target := i + 1
		if res[target].found || res[target].exempt || ns[target].kind == plain || !equalsGap(answer, ns[i], ns[target]) {
			continue
		}
		expr, constants, ok := expression(answer, ns, res, i)
		if ok && matches(expr, ns[target]) {
			res[target] = result{found: true, derived: true}
			for _, c := range constants {
				res[c].exempt = true
			}
		}
	}
}

// gap returns the text between two numbers with units and emphasis removed, or false across lines.
func gap(answer string, from, to int) (string, bool) {
	if to-from > 40 || to < from {
		return "", false
	}
	s := answer[from:to]
	if strings.Contains(s, "\n") {
		return "", false
	}
	for _, u := range []string{"USDT", "USDC", "USD", "BTC", "ETH", "CNY", "美元", "元", "**", "$", "¥", " ", "\t", "　"} {
		s = strings.ReplaceAll(s, u, "")
	}
	return s, true
}

func equalsGap(answer string, a, b number) bool {
	s, ok := gap(answer, a.end, b.start)
	s = strings.TrimLeft(s, ")）")
	return ok && (s == "=" || s == "≈" || s == "＝")
}

type token struct {
	op  rune // 0 for a value
	val float64
}

// operators parses a gap between operands: closing brackets, one operator, opening brackets.
func operators(s string) ([]token, bool) {
	var out []token
	binary := 0
	for _, c := range s {
		switch c {
		case '(', '（':
			c = '('
		case ')', '）':
			c = ')'
		case '+', '＋':
			c, binary = '+', binary+1
		case '-', '−', '－':
			c, binary = '-', binary+1
		case '×', '*', 'x', '·':
			c, binary = '*', binary+1
		case '÷', '/':
			c, binary = '/', binary+1
		default:
			return nil, false
		}
		out = append(out, token{op: c})
	}
	return out, binary == 1
}

// expression collects the calculation ending at ns[last], walking back while operators join the numbers.
func expression(answer string, ns []number, res []result, last int) ([]token, []int, bool) {
	var rev []token
	traced, ops := false, 0
	var constants []int
	i := last
	for {
		n, r := ns[i], res[i]
		// a bare 100 or 1000 is a unit conversion, not an input that needs a source
		constant := n.decimals == 0 && n.scale == 1 && !n.pct && !n.currency && (n.val == 100 || n.val == 1000)
		if n.kind != plain && !r.found && !r.exempt {
			if !constant {
				return nil, nil, false
			}
			constants = append(constants, i)
		}
		traced = traced || r.found
		v := n.mag
		if n.sign < 0 {
			v = -v
		}
		if n.pct {
			v /= 100
		}
		rev = append(rev, token{val: v})
		if i == 0 || len(rev) >= maxOperands {
			break
		}
		s, ok := gap(answer, ns[i-1].end, n.start)
		if !ok {
			break
		}
		join, ok := operators(s)
		if !ok {
			break
		}
		ops++
		for k := len(join) - 1; k >= 0; k-- {
			rev = append(rev, join[k])
		}
		i--
	}
	out := make([]token, 0, len(rev)+4)
	// brackets opening before the first operand and closing after the last one
	lead := answer[max(0, ns[i].start-8):ns[i].start]
	for range strings.Count(lead, "(") + strings.Count(lead, "（") {
		out = append(out, token{op: '('})
	}
	for k := len(rev) - 1; k >= 0; k-- {
		out = append(out, rev[k])
	}
	tail := answer[ns[last].end:min(len(answer), ns[last].end+8)]
	tail, _, _ = strings.Cut(tail, "=")
	tail, _, _ = strings.Cut(tail, "≈")
	for range strings.Count(tail, ")") + strings.Count(tail, "）") {
		out = append(out, token{op: ')'})
	}
	return out, constants, traced && ops > 0
}

func matches(expr []token, n number) bool {
	v, rest, ok := sum(expr, 0)
	if !ok || len(rest) != 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return false
	}
	want := n.mag
	if n.sign < 0 {
		want = -want
	}
	if n.pct {
		// "a / b = 20%" and "a / b × 100 = 20%" are both usual
		return math.Abs(v*100-want) <= n.tol || n.sign == 0 && math.Abs(-v*100-want) <= n.tol || math.Abs(v-want) <= n.tol
	}
	return math.Abs(v-want) <= n.tol || n.sign == 0 && math.Abs(-v-want) <= n.tol
}

func sum(ts []token, depth int) (float64, []token, bool) {
	v, ts, ok := product(ts, depth)
	for ok && len(ts) > 0 && (ts[0].op == '+' || ts[0].op == '-') {
		op := ts[0].op
		var w float64
		w, ts, ok = product(ts[1:], depth)
		if op == '-' {
			w = -w
		}
		v += w
	}
	return v, ts, ok
}

func product(ts []token, depth int) (float64, []token, bool) {
	v, ts, ok := operand(ts, depth)
	for ok && len(ts) > 0 && (ts[0].op == '*' || ts[0].op == '/') {
		op := ts[0].op
		var w float64
		w, ts, ok = operand(ts[1:], depth)
		if op == '/' {
			v /= w
		} else {
			v *= w
		}
	}
	return v, ts, ok
}

func operand(ts []token, depth int) (float64, []token, bool) {
	switch {
	case len(ts) == 0 || depth > 8:
		return 0, ts, false
	case ts[0].op == 0:
		return ts[0].val, ts[1:], true
	case ts[0].op == '(':
		v, rest, ok := sum(ts[1:], depth+1)
		if !ok || len(rest) == 0 || rest[0].op != ')' {
			return 0, rest, false
		}
		return v, rest[1:], true
	}
	return 0, ts, false
}
