package derive

import (
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"testing"

	"github.com/banbox/banbot/orm"
)

type exprGen struct {
	rng  *rand.Rand
	vars []string
}

func (g *exprGen) leaf() string {
	if g.rng.Intn(5) == 0 {
		return []string{"0", "1", "2.5", "-3", "0/0", "100"}[g.rng.Intn(6)]
	}
	return g.vars[g.rng.Intn(len(g.vars))]
}

func (g *exprGen) window() int { return 1 + g.rng.Intn(6) }

func (g *exprGen) expr(depth int, rolling bool) string {
	if depth <= 0 {
		return g.leaf()
	}
	sub := func() string { return g.expr(depth-1, rolling) }
	switch k := g.rng.Intn(24); {
	case k < 9:
		return "(" + sub() + []string{"+", "-", "*", "/", "^", "==", ">=", "&&", "||"}[k] + sub() + ")"
	case k == 9:
		return []string{"!", "-"}[g.rng.Intn(2)] + "(" + sub() + ")"
	case k < 14:
		return []string{"abs", "log", "exp", "sqrt", "sign"}[k-10] + "(" + sub() + ")"
	case k == 14:
		return fmt.Sprintf("%s(%s,%s,%s)", []string{"min", "max", "mean", "sum"}[g.rng.Intn(4)], sub(), sub(), sub())
	case k == 15:
		return fmt.Sprintf("clip(%s,%s,%s)", sub(), sub(), sub())
	case k == 16:
		return fmt.Sprintf("if(%s,%s,%s)", sub(), sub(), sub())
	case k == 17:
		return fmt.Sprintf("nz(%s,%s)", sub(), sub())
	case !rolling:
		return g.leaf()
	case k < 22:
		fn := []string{"lag", "delta", "ret", "ma", "ema", "std", "zscore", "highest", "lowest", "tsum", "sum_n"}[g.rng.Intn(11)]
		return fmt.Sprintf("%s(%s,%d)", fn, sub(), g.window())
	default:
		fn := []string{"corr", "beta"}[g.rng.Intn(2)]
		return fmt.Sprintf("%s(%s,%s,%d)", fn, sub(), sub(), g.window())
	}
}

func randomValue(rng *rand.Rand, prev float64) float64 {
	switch rng.Intn(20) {
	case 0:
		return math.NaN()
	case 1:
		return math.Inf(1 - 2*rng.Intn(2))
	case 2:
		return 0
	case 3, 4, 5:
		return prev // flat stretches exercise the moment reset
	case 6:
		return math.Copysign(0, -1)
	}
	return rng.NormFloat64()*10 + 50
}

func sameBits(a, b []float64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if math.Float64bits(a[i]) != math.Float64bits(b[i]) {
			return false
		}
	}
	return true
}

func TestEvaluatorMatchesStringReference(t *testing.T) {
	rng := rand.New(rand.NewSource(20260101))
	skipped := 0
	for prog := 0; prog < 300; prog++ {
		ohlc := prog%3 == 0
		g := &exprGen{rng: rng, vars: []string{"A", "B", "A.volume", "B.high"}}
		spec := Spec{OHLC: ohlc}
		if ohlc {
			g.vars = []string{"A", "B"}
		}
		for i := 0; i < 1+rng.Intn(3); i++ {
			spec.Outputs = append(spec.Outputs, Output{fmt.Sprintf("o%d", i), g.expr(1+rng.Intn(4), !(ohlc && i == 0))})
		}
		spec.TimeFrame = "1m"
		p, err := Compile(&spec)
		if err != nil {
			skipped++
			continue // the generator may exceed limits or reference nothing
		}
		a, b := p.NewEvaluator(), newRefEvaluator(p)
		legs := make([][]float64, p.NumLegs())
		for i := range legs {
			legs[i] = make([]float64, len(p.legs[i].Fields))
		}
		for step := 0; step < 200; step++ {
			for _, leg := range legs {
				for j := range leg {
					leg[j] = randomValue(rng, leg[j])
				}
			}
			var barsA, barsB [4]float64
			got := append([]float64(nil), a.Eval(legs, &barsA)...)
			want := b.Eval(legs, &barsB)
			if !sameBits(got, want) || !sameBits(barsA[:], barsB[:]) {
				t.Fatalf("program %d step %d spec=%+v\n got %v %v\nwant %v %v", prog, step, spec.Outputs, got, barsA, want, barsB)
			}
		}
	}
	if skipped > 60 {
		t.Fatalf("generator rejected %d/300 programs", skipped)
	}
}

// TestAlignerOutputMatchesMapReference checks the block-boxed output map is
// deeply equal (types, keys, values) to a plainly built one.
func TestAlignerOutputMatchesMapReference(t *testing.T) {
	for _, ohlc := range []bool{false, true} {
		spec := Spec{OHLC: ohlc, Outputs: []Output{{"s", "A-B"}, {"z", "ma(s,3)"}}}
		if ohlc {
			spec.Outputs = []Output{{"s", "A-B"}, {"z", "ma(A.volume,3)"}}
		}
		p := compileTest(t, spec)
		al, ref := p.NewAligner(FillFFill), newRefEvaluator(p)
		rng := rand.New(rand.NewSource(7))
		var out [2]orm.DataSeries
		for step := 0; step < 100; step++ {
			legs := make([][]float64, p.NumLegs())
			emitted := 0
			for leg := range legs {
				legs[leg] = make([]float64, len(p.legs[leg].Fields))
				row := &orm.DataSeries{TimeMS: int64(step) * 10, EndMS: int64(step)*10 + 10, Closed: true, Values: map[string]any{}}
				for j, f := range p.legs[leg].Fields {
					legs[leg][j] = randomValue(rng, 5)
					if step%7 == 3 && j == 0 {
						row.Values[f] = nil
						legs[leg][j] = math.NaN()
					} else {
						row.Values[f] = legs[leg][j]
					}
				}
				n, _ := al.Push(leg, row, &out)
				emitted += n
			}
			if emitted != 1 {
				t.Fatalf("step %d: want 1 row, got %d", step, emitted)
			}
			var bars [4]float64
			res := ref.Eval(legs, &bars)
			want := map[string]any{"stale": 0}
			for i, v := range res {
				want[p.names[i]] = v
			}
			if ohlc {
				want["open"], want["high"], want["low"], want["close"], want["volume"] = bars[0], bars[1], bars[2], bars[3], 0.0
			}
			if !deepEqualBits(out[0].Values, want) {
				t.Fatalf("step %d: got %v want %v", step, out[0].Values, want)
			}
		}
	}
}

func deepEqualBits(got, want map[string]any) bool {
	if len(got) != len(want) {
		return false
	}
	for k, w := range want {
		g, ok := got[k]
		if !ok || reflect.TypeOf(g) != reflect.TypeOf(w) {
			return false
		}
		if wf, isF := w.(float64); isF {
			if math.Float64bits(g.(float64)) != math.Float64bits(wf) {
				return false
			}
		} else if g != w {
			return false
		}
	}
	return true
}
