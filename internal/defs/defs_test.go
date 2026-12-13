package defs

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
)

func f(v float64) *float64 { return &v }

func TestSchemaValidateDefaultsAndCheck(t *testing.T) {
	s := Schema{
		{Name: "n", Type: Integer, Default: 5, Minimum: f(1), Maximum: f(10)},
		{Name: "x", Type: Number, Default: 0.5},
		{Name: "flag", Type: Boolean, Default: true},
		{Name: "mode", Type: String, Default: "a"},
	}
	if err := s.Check(); err != nil {
		t.Fatal(err)
	}
	if d := s.Defaults(); len(d) != 3 || d["n"] != 5 || d["flag"] != 1 {
		t.Fatalf("defaults: %v", d)
	}
	if err := s.Validate(map[string]float64{"n": 3, "x": -2, "flag": 0}); err != nil {
		t.Fatal(err)
	}
	for name, v := range map[string]map[string]float64{
		"unknown": {"zz": 1}, "low": {"n": 0}, "high": {"n": 11}, "frac": {"n": 1.5}, "flag": {"flag": 2},
		"string": {"mode": 1},
	} {
		if err := s.Validate(v); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	if (Schema{{Name: "a", Type: Number}, {Name: "a", Type: Number}}).Check() == nil {
		t.Fatal("duplicate names accepted")
	}
	if (Schema{{Name: "a", Type: "bad"}}).Check() == nil {
		t.Fatal("bad type accepted")
	}
	if (Schema{{Name: "a", Type: Number, Minimum: f(2), Maximum: f(1)}}).Check() == nil {
		t.Fatal("inverted bounds accepted")
	}
}

func TestHyperRoundTripAndAxes(t *testing.T) {
	hp := []*core.Param{{Name: "p", Min: 1, Max: 100, IsInt: true}, core.PNormF(0, 10, 5, 1)}
	hp[1].Name = "q"
	s := SchemaFromHyper(hp)
	if s[0].Type != Integer || !s[1].Normal || s[1].Mean != 5 {
		t.Fatalf("schema: %+v", s)
	}
	axes, err := s.Axes()
	if err != nil {
		t.Fatal(err)
	}
	for i, ax := range axes {
		lo, hi := ax.Space()
		wlo, whi := hp[i].OptSpace()
		if lo != wlo || hi != whi {
			t.Fatalf("axis %d space %v,%v want %v,%v", i, lo, hi, wlo, whi)
		}
		got, ok := ax.Regular(lo + (hi-lo)*0.3)
		want, wok := hp[i].ToRegular(lo + (hi-lo)*0.3)
		if got != want || ok != wok {
			t.Fatalf("axis %d regular %v,%v want %v,%v", i, got, ok, want, wok)
		}
	}
	if _, err := (Schema{{Name: "u", Type: Number}}).Axes(); err == nil {
		t.Fatal("unbounded parameter searchable")
	}
}

func TestNarrowStaysInsideDeclaredBounds(t *testing.T) {
	s := Schema{{Name: "n", Type: Integer, Minimum: f(1), Maximum: f(10)}}
	n, err := s.Narrow("n", 2, 4)
	if err != nil || *n[0].Minimum != 2 || *n[0].Maximum != 4 || *s[0].Minimum != 1 {
		t.Fatalf("narrow: %+v %v (orig %+v)", n, err, s)
	}
	if _, err := s.Narrow("n", 0, 4); err == nil {
		t.Fatal("out-of-range narrowing accepted")
	}
	if _, err := s.Narrow("zz", 2, 4); err == nil {
		t.Fatal("unknown parameter narrowed")
	}
}

func TestRegistryDescribeOnce(t *testing.T) {
	r := NewRegistry[func() int]("t")
	if err := r.Register(Definition[func() int]{Name: ""}); err == nil {
		t.Fatal("unnamed definition accepted")
	}
	if err := r.Register(Definition[func() int]{Name: "d", Build: func() int { return 7 }}); err != nil {
		t.Fatal(err)
	}
	if err := r.Register(Definition[func() int]{Name: "d"}); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("duplicate: %v", err)
	}
	schema := Schema{{Name: "n", Type: Integer, Minimum: f(1)}}
	if err := r.Describe("d", "", schema); err == nil {
		t.Fatal("versionless description accepted")
	}
	if err := r.Describe("d", "v1", schema); err != nil {
		t.Fatal(err)
	}
	if err := r.Describe("d", "v2", schema); err == nil {
		t.Fatal("second description accepted")
	}
	if err := r.Describe("none", "v1", nil); err == nil {
		t.Fatal("unknown definition described")
	}
	*schema[0].Minimum = 99
	got, _ := r.Lookup("d")
	if got.Build() != 7 || got.Version != "v1" || *got.Schema[0].Minimum != 1 {
		t.Fatalf("lookup: %+v", got)
	}
	*got.Schema[0].Minimum = 50
	if again, _ := r.Lookup("d"); *again.Schema[0].Minimum != 1 {
		t.Fatal("lookup leaks the stored schema")
	}
}
