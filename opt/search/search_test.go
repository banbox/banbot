package search

import (
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/defs"
)

func space() []*core.Param {
	return []*core.Param{{Name: "p", Min: 1, Max: 100}, {Name: "q", Min: 0, Max: 1}}
}

// drive runs a sampler to completion with the given batch size; the loss is a smooth function of the parameters.
func drive(t *testing.T, name string, seed int64, rounds, batch int) []map[string]float64 {
	t.Helper()
	sampler, err := New(name, Spec{Schema: defs.SchemaFromHyper(space()), Rounds: rounds, Seed: seed})
	if err != nil {
		t.Fatal(err)
	}
	var got []map[string]float64
	for {
		asked := sampler.Ask(batch)
		if len(asked) == 0 {
			break
		}
		results := make([]Result, 0, len(asked))
		for _, trial := range asked {
			got = append(got, trial.Params)
			p, q := trial.Params["p"], trial.Params["q"]
			results = append(results, Result{Number: trial.Number, Loss: math.Abs(p-30)/100 + math.Abs(q-0.4)})
		}
		sampler.Tell(results)
	}
	return got
}

func TestUnknownSamplerListsRegisteredNames(t *testing.T) {
	_, err := New("nope", Spec{Schema: defs.SchemaFromHyper(space()), Rounds: 1})
	if err == nil || !strings.Contains(err.Error(), "invalid sampler") || !strings.Contains(err.Error(), "bayes") {
		t.Fatalf("unknown sampler error = %v", err)
	}
}

func TestSamplersAreRegistered(t *testing.T) {
	want := []string{"bayes", "bipop-cmaes", "cmaes", "grid", "ipop-cmaes", "random", "tpe"}
	if got := SamplerNames(); !reflect.DeepEqual(got, want) {
		t.Fatalf("sampler names = %v, want %v", got, want)
	}
}

// the same seed and batch size reproduce a run; another seed does not
func TestSamplersAreDeterministicPerSeed(t *testing.T) {
	for _, name := range []string{"random", "tpe", "cmaes", "ipop-cmaes", "bipop-cmaes", "bayes"} {
		t.Run(name, func(t *testing.T) {
			a, b := drive(t, name, 3, 12, 4), drive(t, name, 3, 12, 4)
			if !reflect.DeepEqual(a, b) {
				t.Fatalf("same seed gave different trials:\n%v\n%v", a, b)
			}
			if len(a) != 12 {
				t.Fatalf("trials = %d, want 12", len(a))
			}
			if c := drive(t, name, 4, 12, 4); reflect.DeepEqual(a, c) {
				t.Fatalf("different seeds gave the same trials: %v", a)
			}
		})
	}
}

// the random sampler does not depend on results, so the trial sequence is the same at any batch size
func TestRandomSequenceIsIndependentOfBatchSize(t *testing.T) {
	if a, b := drive(t, "random", 9, 10, 1), drive(t, "random", 9, 10, 5); !reflect.DeepEqual(a, b) {
		t.Fatalf("batch size changed the random sequence:\n%v\n%v", a, b)
	}
}

func TestSamplersStayInsideTheSpace(t *testing.T) {
	for _, name := range []string{"random", "tpe", "cmaes", "bayes"} {
		for _, params := range drive(t, name, 1, 20, 3) {
			if params["p"] < 1 || params["p"] > 100 || params["q"] < 0 || params["q"] > 1 {
				t.Fatalf("%s left the space: %v", name, params)
			}
		}
	}
}

// the model phase of bayes needs every earlier result: it never asks ahead of the told trials
func TestBayesModelPhaseIsSequential(t *testing.T) {
	sampler, err := New("bayes", Spec{Schema: defs.SchemaFromHyper(space()), Rounds: 8, Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	asked := sampler.Ask(8)
	if len(asked) != 4 {
		t.Fatalf("first ask = %d trials, want the 4 random-phase trials", len(asked))
	}
	results := make([]Result, len(asked))
	for i, trial := range asked {
		results[i] = Result{Number: trial.Number, Loss: float64(i)}
	}
	sampler.Tell(results)
	for round := 0; round < 4; round++ {
		next := sampler.Ask(8)
		if len(next) != 1 {
			t.Fatalf("model round %d asked %d trials, want 1", round, len(next))
		}
		sampler.Tell([]Result{{Number: next[0].Number, Loss: 1}})
	}
	if rest := sampler.Ask(1); len(rest) != 0 {
		t.Fatalf("sampler asked past its rounds: %v", rest)
	}
}

func TestGridPointsEnumerateLastParameterFastest(t *testing.T) {
	points := GridPoints([]string{"fast", "slow"}, map[string][]float64{"fast": {1, 2}, "slow": {10, 20}})
	want := []map[string]float64{{"fast": 1, "slow": 10}, {"fast": 1, "slow": 20}, {"fast": 2, "slow": 10}, {"fast": 2, "slow": 20}}
	if !reflect.DeepEqual(points, want) {
		t.Fatalf("points = %v, want %v", points, want)
	}
	sampler, err := New("grid", Spec{Points: points})
	if err != nil {
		t.Fatal(err)
	}
	if first := sampler.Ask(3); len(first) != 3 || first[2].Params["fast"] != 2 {
		t.Fatalf("grid ask = %v", first)
	}
	if rest := sampler.Ask(3); len(rest) != 1 {
		t.Fatalf("grid tail = %v", rest)
	}
	if _, err := New("grid", Spec{}); err == nil {
		t.Fatal("a grid without points must be rejected")
	}
}

func TestPickersFallBackToDefaultAndFallback(t *testing.T) {
	pickers := NewPickers[*int]("test.pickers", "max", func(items []*int) *int { return items[0] })
	pickers.Register("max", func(items []*int) *int {
		best := items[0]
		for _, it := range items {
			if *it > *best {
				best = it
			}
		}
		return best
	})
	pickers.Register("none", func([]*int) *int { return nil })
	a, b := 1, 5
	items := []*int{&a, &b}
	if got, known := pickers.Best(items, "max"); got != &b || !known {
		t.Fatalf("max = %v %v", got, known)
	}
	if got, known := pickers.Best(items, "unknown"); got != &b || known {
		t.Fatalf("unknown name must use the default: %v %v", got, known)
	}
	if got, _ := pickers.Best(items, "none"); got != &b {
		t.Fatal("a picker that cannot decide must fall back to the default")
	}
	if got, _ := pickers.Best(nil, "max"); got != nil {
		t.Fatal("empty set must give nil")
	}
}
