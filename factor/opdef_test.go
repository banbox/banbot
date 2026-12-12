package factor

import (
	"encoding/json"
	"math"
	"math/rand"
	"sort"
	"testing"
)

func TestValidityJSONKeepsNames(t *testing.T) {
	for _, v := range []Validity{Valid, Missing, Null, NotNumeric, NonFinite, Warmup, Stale} {
		raw, err := json.Marshal(Numeric{math.NaN(), v})
		if err != nil {
			t.Fatal(err)
		}
		want := `{"Value":null,"Validity":"` + v.String() + `"}`
		if v == Valid {
			want = `{"Value":null,"Validity":"valid"}`
		}
		if string(raw) != want {
			t.Fatalf("%s: got %s want %s", v, raw, want)
		}
		var back Numeric
		if err := json.Unmarshal(raw, &back); err != nil || back.Validity != v {
			t.Fatalf("%s: roundtrip %v %v", v, back.Validity, err)
		}
	}
	raw, _ := json.Marshal(map[Validity]int{Missing: 2, Warmup: 1})
	if string(raw) != `{"missing":2,"warmup":1}` {
		t.Fatalf("map key form: %s", raw)
	}
	var bad Validity
	if err := json.Unmarshal([]byte(`"bogus"`), &bad); err == nil {
		t.Fatal("unknown validity name accepted")
	}
}

func TestOpRegistryPointwise(t *testing.T) {
	if def, ok := LookupOp("add"); !ok || def.Kind != OpPointwise || def.Arity != 2 {
		t.Fatalf("add: %+v %v", def, ok)
	}
	if def, ok := LookupOp("sma"); !ok || def.Kind != OpTechnical {
		t.Fatalf("sma: %+v %v", def, ok)
	}
	if _, ok := LookupOp("nope"); ok {
		t.Fatal("unknown op resolved")
	}
	clip := opRegistry.Get("clip").Bind(NodeSpec{Parameters: map[string]float64{"lo": -1, "hi": 1}})
	if got := clip([]Numeric{{5, Valid}}); got != (Numeric{1, Valid}) {
		t.Fatalf("clip: %+v", got)
	}
	bad := Numeric{math.NaN(), Missing}
	if got := opRegistry.Get("add").Bind(NodeSpec{})([]Numeric{{1, Valid}, bad}); got.Validity != Missing {
		t.Fatalf("add propagation: %+v", got)
	}
	lin := linearEvaluator(NodeSpec{Parameters: map[string]float64{"weight0": 2, "weight1": -1}}, 2)
	if got := lin([]Numeric{{3, Valid}, {1, Valid}}); got != (Numeric{5, Valid}) {
		t.Fatalf("linear: %+v", got)
	}
}

func TestRankWithinMatchesBinarySearch(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for iter := 0; iter < 200; iter++ {
		n := 1 + rng.Intn(40)
		points := make([]point, n)
		for i := range points {
			points[i] = point{int32(i), int32(i), float64(rng.Intn(12))}
		}
		sort.Slice(points, func(i, j int) bool { return points[i].value < points[j].value })
		targets := make([]point, 30)
		for i := range targets {
			targets[i] = point{int32(i), int32(i), float64(rng.Intn(16)) - 2}
		}
		want := make([]Numeric, len(targets))
		for _, p := range targets {
			lower := sort.Search(len(points), func(i int) bool { return points[i].value >= p.value })
			upper := sort.Search(len(points), func(i int) bool { return points[i].value > p.value })
			want[p.pos] = Numeric{float64(lower+upper-1) / 2, Valid}
		}
		got := make([]Numeric, len(targets))
		rankWithin(points, targets, got, false)
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("iter %d target %d: got %v want %v", iter, i, got[i], want[i])
			}
		}
	}
}
