package expr

import (
	"fmt"
	"math"
	"math/rand"
	"regexp"
	"strings"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/orm/derive"
	"github.com/banbox/banbot/pkg/exprlang"
)

// The derived-series language (package derive, scalar per-bar executor) and the factor language (this
// package, DAG executor) share one front end. Where their catalogues overlap and the data is finite, the
// same expression must give the same numbers on both executors. overlapCatalogue is the single list of that
// overlap: derive name -> factor name for functions whose arguments keep the same order. {a} and {b} stand
// for the two input fields.
var overlapCatalogue = map[string]string{
	"abs": "abs", "log": "log", "sqrt": "sqrt", "sign": "sign", "pow": "pow", "min": "min", "max": "max",
	"clip": "clip", "if": "where",
	"lag": "ts.lag", "ret": "ts.return", "ema": "ts.ema", "ma": "ts.sma", "highest": "ts.highest",
	"lowest": "ts.lowest", "tsum": "ts.sum", "zscore": "ts.zscore", "corr": "ts.corr", "beta": "ts.beta",
}

// overlapExpressions use derive spelling; the factor spelling is derived mechanically with factorize.
var overlapExpressions = []string{
	"{a}+{b}", "{a}-{b}*2", "{a}/{b}", "-{a}+ +{b}", "({a}+{b})/2-({a}-{b})", "{a}>{b}", "{a}<={b}", "{a}>=2.5", "{a}<{b}",
	"abs({a}-{b})", "log({a})", "sqrt({b})", "sign({a}-{b})", "pow({a},2)", "min({a},{b})", "max({a},{b})",
	"clip({a},1,3)", "if({a}>{b},{a},{b})", "lag({a},3)", "ret({a},3)", "ema({a},4)", "ma({a},4)",
	"highest({a},4)", "lowest({b},4)", "tsum({a},5)", "zscore({a},5)", "corr({a},{b},6)", "beta({a},{b},6)",
	"ma({a},3)-ma({a},7)", "ret(ema({a},3)+{b},2)", "log(ma({a}/{b},3))", "lag({a},2)*{b}-lag({b},2)",
}

// factorize rewrites a derive-spelled expression into factor spelling through the shared parser, so the
// translation itself exercises the front end and cannot drift from the overlap catalogue.
func factorize(t testing.TB, src string) string {
	t.Helper()
	tree, err := exprlang.Parse(src, exprlang.Limits{}, nil)
	if err != nil {
		t.Fatalf("%q: %v", src, err)
	}
	var render func(n *exprlang.Node) string
	render = func(n *exprlang.Node) string {
		switch n.Kind {
		case exprlang.Num:
			return n.Name
		case exprlang.Ref:
			return "kline." + n.Name
		case exprlang.Unary:
			return "(" + n.Op + render(n.Args[0]) + ")"
		case exprlang.Binary:
			return "(" + render(n.Args[0]) + n.Op + render(n.Args[1]) + ")"
		}
		args := make([]string, len(n.Args))
		for i, a := range n.Args {
			args[i] = render(a)
		}
		name := overlapCatalogue[n.Name]
		switch n.Name {
		case "ret", "ema", "ma", "highest", "lowest", "tsum", "lag", "zscore", "corr", "beta":
			if name == "" {
				t.Fatalf("%s missing from overlap catalogue", n.Name)
			}
		case "if", "abs", "log", "sqrt", "sign", "pow", "min", "max", "clip":
		default:
			t.Fatalf("%s is not an overlap function", n.Name)
		}
		return name + "(" + strings.Join(args, ",") + ")"
	}
	return render(tree)
}

var fieldRef = regexp.MustCompile(`\b[ab]\b`)

type overlapData struct{ a, b []float64 }

func newOverlapData(rng *rand.Rand, n int) overlapData {
	d := overlapData{make([]float64, n), make([]float64, n)}
	for i := range d.a {
		d.a[i] = 1 + 4*rng.Float64()
		d.b[i] = 1 + 4*rng.Float64()
	}
	return d
}

func deriveSeries(t testing.TB, expression string, d overlapData) []float64 {
	t.Helper()
	prog, err := derive.Compile(&derive.Spec{TimeFrame: "1h", Outputs: []derive.Output{{Name: "out", Expr: expression}},
		Legs: map[string]derive.Leg{"a": {Symbol: "X", Field: "a"}, "b": {Symbol: "X", Field: "b"}}})
	if err != nil {
		t.Fatalf("derive %q: %v", expression, err)
	}
	fields := prog.Fields(0)
	ev := prog.NewEvaluator()
	out := make([]float64, len(d.a))
	row := [][]float64{make([]float64, len(fields))}
	for i := range out {
		for j, f := range fields {
			row[0][j] = map[string][]float64{"a": d.a, "b": d.b}[f][i]
		}
		out[i] = ev.Eval(row, nil)[0]
	}
	return out
}

func factorSeries(t testing.TB, expression string, d overlapData) []fcore.Numeric {
	t.Helper()
	p, err := Compile(specFor(expression))
	if err != nil {
		t.Fatalf("factor %q: %v", expression, err)
	}
	snaps := make([]*fcore.Snapshot, len(d.a))
	for i := range snaps {
		snaps[i] = snapshot(t, int64(i+1)*1000, map[int32]map[string]any{1: {"a": d.a[i], "b": d.b[i]}})
	}
	batch, err := p.Batch(snaps, len(snaps))
	if err != nil {
		t.Fatalf("factor batch %q: %v", expression, err)
	}
	out := make([]fcore.Numeric, len(snaps))
	for i := range out {
		out[i] = batch[i].Values["score"][1]
	}
	return out
}

func compareExecutors(t *testing.T, derived string, d overlapData) {
	t.Helper()
	factor := factorize(t, derived)
	got, want := deriveSeries(t, derived, d), factorSeries(t, factor, d)
	for i := range got {
		valid := want[i].Validity == fcore.Valid
		if valid != !math.IsNaN(got[i]) {
			t.Fatalf("%q bar %d: derive %v, factor %+v (%s)", derived, i, got[i], want[i], factor)
		}
		if valid && math.Abs(got[i]-want[i].Value) > 1e-9*(1+math.Abs(want[i].Value)) {
			t.Fatalf("%q bar %d: derive %.12g, factor %.12g (%s)", derived, i, got[i], want[i].Value, factor)
		}
	}
}

func TestDeriveFactorOverlapCatalogue(t *testing.T) {
	d := newOverlapData(rand.New(rand.NewSource(7)), 48)
	for _, src := range overlapExpressions {
		src = strings.NewReplacer("{a}", "a", "{b}", "b").Replace(src)
		t.Run(src, func(t *testing.T) { compareExecutors(t, src, d) })
	}
}

// TestDeriveFactorOverlapRandom compares randomly generated expressions over the overlap grammar.
func TestDeriveFactorOverlapRandom(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	d := newOverlapData(rng, 40)
	// positive-domain generator: every subexpression stays finite for the positive inputs
	var gen func(depth int) string
	gen = func(depth int) string {
		if depth == 0 || rng.Intn(5) == 0 {
			return []string{"a", "b", "2", "0.5", "1.5e0"}[rng.Intn(5)]
		}
		x, y := gen(depth-1), gen(depth-1)
		switch rng.Intn(12) {
		case 0:
			return fmt.Sprintf("(%s+%s)", x, y)
		case 1:
			return fmt.Sprintf("(%s-%s)", x, y)
		case 2:
			return fmt.Sprintf("(%s*%s)", x, y)
		case 3:
			return fmt.Sprintf("(%s/(abs(%s)+1))", x, y)
		case 4:
			return fmt.Sprintf("log(abs(%s)+1)", x)
		case 5:
			return fmt.Sprintf("sqrt(abs(%s))", x)
		case 6:
			return fmt.Sprintf("if(%s>%s,%s,%s)", x, y, y, x)
		case 7:
			return fmt.Sprintf("lag(%s,%d)", x, 1+rng.Intn(4))
		case 8:
			return fmt.Sprintf("ma(%s,%d)", x, 2+rng.Intn(4))
		case 9:
			return fmt.Sprintf("ema(%s,%d)", x, 2+rng.Intn(4))
		case 10:
			return fmt.Sprintf("max(%s,%s)", x, y)
		default:
			return fmt.Sprintf("-%s", x)
		}
	}
	for range 150 {
		src := gen(4)
		if !fieldRef.MatchString(src) {
			continue
		}
		compareExecutors(t, src, d)
	}
}

// TestDeriveFactorSharedFrontEnd states the one place the languages deliberately diverge: operators and
// reference forms only one executor implements parse everywhere and are rejected by the other at lowering.
func TestDeriveFactorSharedFrontEnd(t *testing.T) {
	for _, src := range []string{"kline.a ^ 2", "kline.a == kline.b", "kline.a && kline.b", "!kline.a", `"X".close`} {
		if _, err := exprlang.Parse(src, exprlang.Limits{}, nil); err != nil {
			t.Fatalf("front end rejects %q: %v", src, err)
		}
		if _, err := Compile(specFor(src)); err == nil {
			t.Fatalf("factor accepted derive-only syntax %q", src)
		}
	}
	for _, src := range []string{"ts.ema(a,3)", "kline.a.b", "a.b.c"} {
		if _, err := derive.Compile(&derive.Spec{TimeFrame: "1h", Outputs: []derive.Output{{Name: "o", Expr: src}},
			Legs: map[string]derive.Leg{"a": {Symbol: "X"}, "kline": {Symbol: "X"}}}); err == nil {
			t.Fatalf("derive accepted factor-only syntax %q", src)
		}
	}
}
