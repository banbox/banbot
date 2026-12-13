package exprlang

import (
	"strings"
	"testing"
)

// sexp renders the tree so tests can state structure compactly.
func sexp(n *Node) string {
	switch n.Kind {
	case Num:
		return n.Name
	case Str:
		return `"` + n.Name + `"`
	case Ref:
		if n.Quoted {
			return `"` + n.Name + `".` + n.Field
		}
		return n.Name
	}
	parts := make([]string, len(n.Args))
	for i, a := range n.Args {
		parts[i] = sexp(a)
	}
	head := n.Op
	if n.Kind == Call {
		head = n.Name + "()"
	}
	return "(" + head + " " + strings.Join(parts, " ") + ")"
}

func TestParseStructure(t *testing.T) {
	for src, want := range map[string]string{
		"1+2*3":                 "(+ 1 (* 2 3))",
		"8/4/2":                 "(/ (/ 8 4) 2)",
		"-a^2":                  "(- (^ a 2))",
		"2^3^2":                 "(^ 2 (^ 3 2))",
		"a<b<c":                 "(< (< a b) c)",
		"a||b&&c==d":            "(|| a (&& b (== c d)))",
		"a>=1 && !b":            "(&& (>= a 1) (! b))",
		"+x - -y":               "(- (+ x) (- y))",
		"ts.ema(kline.close,3)": "(ts.ema() kline.close 3)",
		`f("a b","c")`:          `(f() "a b" "c")`,
		`"BTC/USDT".close * 2`:  `(* "BTC/USDT".close 2)`,
		`"BTC"`:                 `"BTC"`,
		"f()":                   "(f() )",
		".5e1+1E-1":             "(+ .5e1 1E-1)",
		"((a))":                 "a",
		"kline.收盘价 + é1":        "(+ kline.收盘价 é1)",
	} {
		n, err := Parse(src, Limits{}, nil)
		if err != nil {
			t.Errorf("%q: %v", src, err)
		} else if got := sexp(n); got != want {
			t.Errorf("%q = %s, want %s", src, got, want)
		}
	}
}

func TestParseErrors(t *testing.T) {
	for src, want := range map[string]string{
		"a +": "expected expression", "a b": "trailing", "f(a,": "expected expression", "f(a": `expected ")"`,
		"1e999": "invalid number", `"open`: "invalid string", "a.": "after dot", `"x".1`: "trailing", `"x". `: "field name", "a;": "trailing",
		"1_000": "trailing", "0x10": "trailing", "a // c": "expected expression", "a[0]": "trailing", "§": "expected expression",
	} {
		_, err := Parse(src, Limits{}, nil)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: error %v, want %q", src, err, want)
		}
	}
}

func TestLimits(t *testing.T) {
	if _, err := Parse(strings.Repeat("(", 10)+"1"+strings.Repeat(")", 10), Limits{MaxDepth: 10}, nil); err == nil || !strings.Contains(err.Error(), "depth") {
		t.Fatalf("depth: %v", err)
	}
	if _, err := Parse(strings.Repeat("(", 9)+"1"+strings.Repeat(")", 9), Limits{MaxDepth: 10}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := Parse("aaaa", Limits{MaxBytes: 3}, nil); err == nil || !strings.Contains(err.Error(), "bytes") {
		t.Fatalf("bytes: %v", err)
	}
	var count int
	for range 2 {
		_, err := Parse("1+2+3", Limits{MaxNodes: 8}, &count)
		if count <= 5 && err != nil {
			t.Fatal(err)
		}
		if count > 8 && (err == nil || !strings.Contains(err.Error(), "AST")) {
			t.Fatalf("shared node budget: count=%d err=%v", count, err)
		}
	}
	if count != 9 {
		t.Fatalf("node count %d", count)
	}
}

func TestLocateAndConst(t *testing.T) {
	if l, c := Locate("ab\ncé+x", 6); l != 2 || c != 3 {
		t.Fatalf("locate %d:%d", l, c)
	}
	n, _ := Parse("-(2)+param.w", Limits{}, nil)
	ref := func(r *Node) (float64, bool) { return 5, r.Name == "param.w" }
	if v, ok := Const(n.Args[0], ref); !ok || v != -2 {
		t.Fatalf("const %v %v", v, ok)
	}
	if _, ok := Const(n, nil); ok {
		t.Fatal("binary is not constant")
	}
	if v, ok := ConstInt(n.Args[1], 1, 10, ref); !ok || v != 5 {
		t.Fatalf("constint %v %v", v, ok)
	}
	if _, ok := ConstInt(n.Args[1], 6, 10, ref); ok {
		t.Fatal("range")
	}
}

func FuzzParse(f *testing.F) {
	for _, s := range []string{"a+b*c", `f("x".y, -1e3)`, "((", "a.b.c(", "\"", ""} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, src string) {
		if n, err := Parse(src, Limits{MaxDepth: 32, MaxNodes: 1000}, nil); (n == nil) == (err == nil) {
			t.Fatalf("exactly one of tree and error: %v %v", n, err)
		}
	})
}

// Blanks around the dots of a dotted name are insignificant: the name is its segments joined by ".".
func TestDottedNameIgnoresBlanks(t *testing.T) {
	for src, want := range map[string]string{"a . b": "a.b", "a.\n b . c": "a.b.c", "ts . ema(x, 3)": "ts.ema", "a.b": "a.b"} {
		n, err := Parse(src, Limits{}, nil)
		if err != nil {
			t.Fatalf("%q: %v", src, err)
		}
		if n.Name != want {
			t.Errorf("%q: name %q, want %q", src, n.Name, want)
		}
	}
}
