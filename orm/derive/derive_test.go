package derive

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
)

func compileTest(t testing.TB, spec Spec) *Program {
	t.Helper()
	spec.TimeFrame = "1m"
	p, err := Compile(&spec)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func assertNumber(t *testing.T, got, want float64, context string) {
	t.Helper()
	if math.IsNaN(want) && math.IsNaN(got) {
		return
	}
	if math.IsNaN(got) || math.IsNaN(want) || math.Abs(got-want) > 1e-9*max(1, math.Abs(want)) {
		t.Fatalf("%s = %.15g, want %.15g", context, got, want)
	}
}

func TestPointwise(t *testing.T) {
	cases := []struct {
		expr string
		want float64
	}{
		{"2 + A*3^2", 38}, {"-2^2 + A", 0}, {"A/2^3^2", 4.0 / 512},
		{"(A+2)/3-1", 1}, {"A * 1.25e-1", .5},
		{"A > 2 && A >= 4 && A < 5 && A <= 4 && A == 4 && A != 3", 1},
		{"!(A == 4) || A == 3 && A != 4", 0}, {"A == 4 || A == 3", 1},
		{"abs(-A)+sqrt(A)", 6}, {"exp(log(A)) + pow(A,2)", 20},
		{"min(5, A, 3)+max(3, A, 5)", 8}, {"mean(2,A,6) + sum(2,A,6)", 16},
		{"sign(-A) + sign(0) + sign(A)", 0}, {"clip(A, 5, 6) + clip(A, 1, 2)", 7},
		{"if(A, A, 0/0) + nz(0/0,A)", 8}, {"if(0,0/0,A) + nz(A,0/0)", 8},
		{"A != 0/0", math.NaN()}, {"0 && 0/0 + A", math.NaN()}, {"A ^ (0/0)", math.NaN()},
		{"if(0/0,A,0)", math.NaN()}, {"min(A,0/0)", math.NaN()}, {"max(A,0/0)", math.NaN()},
		{"nz(A.missing,0)", 0},
	}
	for _, tc := range cases {
		t.Run(tc.expr, func(t *testing.T) {
			p := compileTest(t, Spec{Outputs: []Output{{"value", tc.expr}}})
			legs := [][]float64{{4}}
			if strings.Contains(tc.expr, ".missing") {
				legs[0][0] = math.NaN()
			}
			assertNumber(t, p.NewEvaluator().Eval(legs, nil)[0], tc.want, tc.expr)
		})
	}
	p := compileTest(t, Spec{Legs: map[string]Leg{"a": {Symbol: "BTC", Field: "volume"}},
		Outputs: []Output{{"spread", `a-"ETH/USDT".close`}, {"signal", "spread*2+a.open"}}})
	if p.Leg(0).Symbol != "BTC" || p.Leg(1).Symbol != "ETH/USDT" || p.Fields(0)[0] != "volume" {
		t.Fatalf("unexpected leg projection: %v", p.legs)
	}
	got := p.NewEvaluator().Eval([][]float64{{10, 3}, {4}}, nil)
	if got[0] != 6 || got[1] != 15 {
		t.Fatalf("ordered outputs = %v", got)
	}
}

func TestCompileErrorsAndCanonical(t *testing.T) {
	for _, expr := range []string{"A +", "A > = 1", "A.$", "sqrt(A, 1)", "log",
		"unknown(A)", "ma(A,0)", "ma(A,A)", "ma(A,2.5)", "ma(A,100001)",
		"A + later", `"unfinished`, "1e+ + A", strings.Repeat("(", maxDepth) + "A"} {
		spec := &Spec{TimeFrame: "1m", Outputs: []Output{{"value", expr}, {"later", "A"}}}
		if _, err := Compile(spec); err == nil || !strings.Contains(err.Error(), "byte") {
			t.Errorf("%q error = %v", expr, err)
		}
	}
	first := &Spec{TimeFrame: "1m", Outputs: []Output{{"value", "pow(A,2) + B"}}}
	second := &Spec{Name: "label", TimeFrame: "1m", Outputs: []Output{{"value", "(a ^ 2.0)+ b"}},
		Legs: map[string]Leg{"b": {Symbol: "B"}, "a": {Symbol: "A", Field: "close"}}}
	id1, err := Canonical(first)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := Canonical(second)
	if err != nil || id1 != id2 {
		t.Fatalf("equivalent specs: %s != %s, %v", id1, id2, err)
	}
}

func TestRollingAgainstNaive(t *testing.T) {
	expressions := []Output{{"past", "lag(X,5)"}, {"change", "delta(X,5)"}, {"returns", "ret(X,5)"},
		{"avg", "ma(X,5)"}, {"smooth", "ema(X,5)"}, {"vol", "std(X,5)"}, {"z", "zscore(X,5)"},
		{"peak", "highest(X,5)"}, {"trough", "lowest(X,5)"}, {"total", "tsum(X,5)"},
		{"total2", "sum_n(X,5)"}, {"rho", "corr(X,Y,5)"}, {"slope", "beta(Y,X,5)"}}
	p := compileTest(t, Spec{Outputs: expressions})
	e := p.NewEvaluator()
	values := [][]float64{{0}, {0}}
	var xs, ys []float64
	var ema float64
	var emaCount int
	for i := 0; i < 150; i++ {
		x := 50 + math.Sin(float64(i)/3) + float64(i%5)
		y := 10 + 3*x + math.Cos(float64(i))
		if i == 11 || i == 45 {
			x = math.NaN()
		}
		xs, ys = append(xs, x), append(ys, y)
		values[0][0], values[1][0] = x, y
		got := e.Eval(values, nil)
		want := make([]float64, len(got))
		for j := range want {
			want[j] = math.NaN()
		}
		if i >= 5 {
			past := xs[i-5]
			want[0], want[1], want[2] = past, x-past, x/past-1
		}
		if math.IsNaN(x) {
			ema, emaCount = 0, 0
		} else {
			emaCount++
			if emaCount <= 5 {
				ema += x / 5
			} else {
				ema = ema*2/3 + x/3
			}
			if emaCount >= 5 {
				want[4] = ema
			}
		}
		if i >= 4 {
			windowX, windowY := xs[i-4:i+1], ys[i-4:i+1]
			var sumX, sumY, m2X, m2Y, cov float64
			hi, lo := x, x
			for j, v := range windowX {
				sumX += v
				sumY += windowY[j]
				hi, lo = math.Max(hi, v), math.Min(lo, v)
			}
			if !math.IsNaN(sumX) {
				meanX, meanY := sumX/5, sumY/5
				for j, v := range windowX {
					dx, dy := v-meanX, windowY[j]-meanY
					m2X, m2Y, cov = m2X+dx*dx, m2Y+dy*dy, cov+dx*dy
				}
				std := math.Sqrt(m2X / 5)
				want[3], want[5], want[6] = meanX, std, (x-meanX)/std
				want[7], want[8], want[9], want[10] = hi, lo, sumX, sumX
				want[11], want[12] = cov/math.Sqrt(m2X*m2Y), cov/m2X
			}
		}
		for j := range got {
			assertNumber(t, got[j], want[j], expressions[j].Expr)
		}
	}
}

func TestRollingLongRunWithNaNGaps(t *testing.T) {
	const window, bars = 31, 10_257
	outputs := []Output{{"hi", "highest(X,31)"}, {"lo", "lowest(X,31)"}, {"sigma", "std(X,31)"},
		{"z", "zscore(X,31)"}, {"slope", "beta(Y,X,31)"}, {"smooth", "ema(X,31)"}}
	e := compileTest(t, Spec{Outputs: outputs}).NewEvaluator()
	xs, ys := make([]float64, bars), make([]float64, bars)
	inputs := [][]float64{{0}, {0}}
	var ema float64
	var finiteRun int
	for i := range xs {
		x := 10_000 + float64(i%13) + math.Sin(float64(i)/11)
		y := 3*x + 5*math.Cos(float64(i)/7)
		if i%503 >= 440 && i%503 < 480 {
			x = 9_990 // A flat window has zero variance and an undefined slope.
		}
		switch i % 503 {
		case 83, 92:
			x = math.NaN()
		case 169, 204:
			y = math.NaN()
		}
		xs[i], ys[i] = x, y
		inputs[0][0], inputs[1][0] = x, y
		got := e.Eval(inputs, nil)
		nan := math.NaN()
		want := [6]float64{nan, nan, nan, nan, nan, nan}
		if math.IsNaN(x) {
			finiteRun, ema = 0, 0
		} else {
			finiteRun++
			if finiteRun <= window {
				ema += x / window
			} else {
				ema = (ema*(window-1) + 2*x) / (window + 1)
			}
			if finiteRun >= window {
				want[5] = ema
			}
		}
		if i >= window-1 {
			wx, wy := xs[i-window+1:i+1], ys[i-window+1:i+1]
			lo, hi := wx[0], wx[0]
			var sumX, sumY float64
			for j, v := range wx {
				lo, hi = math.Min(lo, v), math.Max(hi, v)
				sumX += v - wx[0]
				sumY += wy[j] - wy[0]
			}
			if !math.IsNaN(sumX) {
				meanX, meanY := sumX/window, sumY/window
				var variance, covariance float64
				for j, v := range wx {
					dx, dy := (v-wx[0])-meanX, (wy[j]-wy[0])-meanY
					variance += dx * dx
					covariance += dx * dy
				}
				want[0], want[1], want[2] = hi, lo, math.Sqrt(variance/window)
				if variance != 0 {
					want[3] = ((x - wx[0]) - meanX) / want[2]
					want[4] = covariance / variance
				}
			}
		}
		for j, value := range got {
			// Compare every sample with a fresh two-pass calculation, including
			// the samples after the 10,000th update.
			if math.IsNaN(value) != math.IsNaN(want[j]) || math.Abs(value-want[j]) > 1e-9*max(1, math.Abs(want[j])) {
				t.Fatalf("bar %d %s = %.15g, want %.15g", i, outputs[j].Expr, value, want[j])
			}
		}
	}
}

func TestEMAReseedsAfterNaN(t *testing.T) {
	e := compileTest(t, Spec{Outputs: []Output{{"value", "ema(X,3)"}}}).NewEvaluator()
	nan := math.NaN()
	inputs := [][]float64{{0}}
	for i, sample := range [][2]float64{
		{1, nan}, {2, nan}, {3, 2}, {9, 5.5}, {nan, nan}, {100, nan}, {nan, nan},
		{4, nan}, {8, nan}, {12, 8}, {20, 14},
	} {
		inputs[0][0] = sample[0]
		assertNumber(t, e.Eval(inputs, nil)[0], sample[1], fmt.Sprintf("EMA bar %d", i))
	}
}

func TestCSEAndOHLC(t *testing.T) {
	p := compileTest(t, Spec{OHLC: true, Outputs: []Output{{"spread", "(A-B)"}, {"avg", "ma(spread,2)"},
		{"double", "ma(A - B,2)+ma(spread,2)"}, {"z", "zscore(A - B,2)"}}})
	var subtractions, averages int
	for _, op := range p.ops {
		switch op.Op {
		case "-":
			subtractions++
		case "ma":
			averages++
		}
	}
	if subtractions != 1 || averages != 1 {
		t.Fatalf("CSE counts = %d, %d", subtractions, averages)
	}
	e := p.NewEvaluator()
	var ohlc [4]float64
	values := [][]float64{{12, 10, 15, 8}, {8, 9, 18, 5}}
	got := e.Eval(values, &ohlc)
	if got[0] != 4 || !math.IsNaN(got[1]) || ohlc != [4]float64{1, 4, -3, 4} {
		t.Fatalf("results %v, OHLC %v", got, ohlc)
	}
	values[0][0] = 14
	got = e.Eval(values, nil)
	if got[0] != 6 || got[1] != 5 || got[2] != 10 || got[3] != 1 {
		t.Fatalf("close-based outputs %v", got)
	}
	for _, expr := range []string{"A.close-B", "lag(A,1)-B"} {
		if _, err := Compile(&Spec{TimeFrame: "1m", OHLC: true, Outputs: []Output{{"spread", expr}}}); err == nil {
			t.Errorf("OHLC accepted %q", expr)
		}
	}
}

func legBar(timeMS int64, close float64, warm bool) *orm.DataSeries {
	return &orm.DataSeries{TimeMS: timeMS, EndMS: timeMS + 10, Closed: true, IsWarmUp: warm, Values: map[string]any{"close": close}}
}

func TestAligner(t *testing.T) {
	p := compileTest(t, Spec{Outputs: []Output{{"value", "A-B"}}})
	for _, policy := range []FillPolicy{FillFFill, FillSkip} {
		a := p.NewAligner(policy)
		var out [2]orm.DataSeries
		if n, _ := a.Push(0, legBar(0, 2, false), &out); n != 0 || a.Flush(10, &out[0]) {
			t.Fatal("cannot fill a leg without history")
		}
		open := legBar(10, 100, false)
		open.Closed = false
		a.Push(0, open, &out)
		a.Push(1, legBar(10, 4, true), &out)
		a.Push(1, legBar(10, 100, false), &out)
		if n, _ := a.Push(0, legBar(10, 8, false), &out); n != 1 || out[0].Values["value"] != 4.0 ||
			out[0].Values["stale"] != 0 || !out[0].IsWarmUp || !out[0].Closed {
			t.Fatalf("complete result: %v %v", n, out[0])
		}
		a.Push(0, legBar(20, 9, false), &out)
		if a.Flush(29, &out[0]) {
			t.Fatal("flushed before close")
		}
		n, _ := a.Push(0, legBar(30, 10, false), &out)
		if policy == FillFFill && (n != 1 || out[0].Values["value"] != 5.0 || out[0].Values["stale"] != 1 ||
			out[0].TimeMS != 20 || !out[0].IsWarmUp) || policy == FillSkip && n != 0 {
			t.Fatalf("force flush: %v %v", n, out[0])
		}
		if n, late := a.Push(1, legBar(20, 100, false), &out); n != 0 || !late {
			t.Fatal("accepted a late leg")
		}
		if emitted := a.Flush(40, &out[0]); emitted != (policy == FillFFill) ||
			emitted && out[0].Values["value"] != 6.0 {
			t.Fatalf("boundary flush: %v %v", emitted, out[0])
		}
		if n, _ := a.Push(0, legBar(40, 11, false), &out); n != 0 {
			t.Fatal("emitted before both fresh legs")
		}
		if n, _ := a.Push(1, legBar(40, 5, false), &out); n != 1 || out[0].IsWarmUp {
			t.Fatal("warmup should clear after last warm leg receives live data")
		}
	}
}

func BenchmarkEval(b *testing.B) {
	p := compileTest(b, Spec{Outputs: []Output{{"s", "log(A) - beta(log(A), log(B), 120)*log(B)"}, {"z", "zscore(s,60)"}}})
	e := p.NewEvaluator()
	legs := [][]float64{{100}, {95}}
	b.ReportAllocs()
	for b.Loop() {
		legs[0][0] += .001
		legs[1][0] += .003
		e.Eval(legs, nil)
	}
}

func BenchmarkAligner(b *testing.B) {
	p := compileTest(b, Spec{Outputs: []Output{{"value", "(A+B)/2-(C+D)/2"}}})
	a := p.NewAligner(FillFFill)
	row := legBar(0, 30, false)
	rows := [2]orm.DataSeries{}
	b.ReportAllocs()
	for b.Loop() {
		for leg := range 4 {
			a.Push(leg, row, &rows)
		}
		row.TimeMS, row.EndMS = row.TimeMS+10, row.EndMS+10
	}
}

// BenchmarkAlignerMulti emits many outputs per bar (the factor/multi-leg case).
func BenchmarkAlignerMulti(b *testing.B) {
	outs := make([]Output, 0, 10)
	for i := range 10 {
		outs = append(outs, Output{fmt.Sprintf("o%d", i), fmt.Sprintf("(A+B)/%d-(C+D)/2", i+1)})
	}
	p := compileTest(b, Spec{Outputs: outs})
	a := p.NewAligner(FillFFill)
	row := legBar(0, 30, false)
	rows := [2]orm.DataSeries{}
	b.ReportAllocs()
	for b.Loop() {
		for leg := range 4 {
			a.Push(leg, row, &rows)
		}
		row.TimeMS, row.EndMS = row.TimeMS+10, row.EndMS+10
	}
}

// BenchmarkCompile covers lexing, parsing, lowering and CSE of a multi-output program.
func BenchmarkCompile(b *testing.B) {
	spec := &Spec{TimeFrame: "1m", Outputs: []Output{
		{"s", "log(A) - beta(log(A), log(B), 120)*log(B)"}, {"z", "zscore(s,60)"},
		{"m", `(A+B)/2 - ("C/USDT".close + D.open)/2`}, {"r", "if(m > 0 && s < 1, ret(m,5), nz(ema(m,20), 0))"}}}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Compile(spec); err != nil {
			b.Fatal(err)
		}
	}
}
