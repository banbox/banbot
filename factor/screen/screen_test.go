package screen

import (
	"encoding/json"
	"math"
	"slices"
	"strings"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
)

func col(values map[int32]float64) map[int32]fcore.Numeric {
	out := map[int32]fcore.Numeric{}
	for sid, v := range values {
		if math.IsNaN(v) {
			out[sid] = fcore.Numeric{Validity: fcore.Missing}
			continue
		}
		out[sid] = fcore.Numeric{Value: v, Validity: fcore.Valid}
	}
	return out
}

func frameOf(columns map[string]map[int32]float64) fcore.Frame {
	f := fcore.Frame{DecisionTime: 1000, Values: map[string]map[int32]fcore.Numeric{}}
	for name, values := range columns {
		f.Values[name] = col(values)
	}
	return f
}

func TestApplyFunnelCountsAndOrder(t *testing.T) {
	nan := math.NaN()
	d := Definition{
		Steps:  []Step{{Name: "listed", Expr: "x"}, {Name: "liquid", Expr: "y"}},
		Rank:   &Rank{Expr: "r"},
		Top:    2,
		Detail: true,
	}
	frame := frameOf(map[string]map[int32]float64{
		"screen_listed": {1: 1, 2: 1, 3: 1, 4: 0, 5: 1, 6: nan}, // 4 fails, 6 invalid (not listed yet), 7 absent
		"screen_liquid": {1: 1, 2: 0, 3: 1, 5: 1},
		"screen_rank":   {1: 5, 3: 9, 5: 9},
	})
	got := Apply(d, frame, []int32{7, 6, 5, 4, 3, 2, 1, 1})
	want := []struct {
		name                        string
		remaining, dropped, invalid int
		sids                        []int32
	}{
		{"candidates", 7, 0, 0, []int32{1, 2, 3, 4, 5, 6, 7}},
		{"listed", 4, 3, 2, []int32{1, 2, 3, 5}},
		{"liquid", 3, 1, 0, []int32{1, 3, 5}},
		{"rank", 2, 1, 0, []int32{3, 5}}, // 3 and 5 tie at 9: the lower sid first; 1 is cut
	}
	if len(got.Steps) != len(want) {
		t.Fatalf("steps = %+v", got.Steps)
	}
	for i, w := range want {
		s := got.Steps[i]
		if s.Name != w.name || s.Remaining != w.remaining || s.Dropped != w.dropped || s.Invalid != w.invalid || !slices.Equal(s.SIDs, w.sids) {
			t.Fatalf("step %d = %+v, want %+v", i, s, w)
		}
	}
	if !slices.Equal(got.Selected, []int32{3, 5}) || got.DecisionTime != 1000 || got.SchemaVersion != SchemaVersion {
		t.Fatalf("report = %+v", got)
	}
}

func TestApplyAscendingRankInvalidRankAndNoDetail(t *testing.T) {
	d := Definition{Rank: &Rank{Expr: "r", Order: "asc"}, Top: 2}
	frame := frameOf(map[string]map[int32]float64{"screen_rank": {1: 3, 2: 1, 3: math.NaN(), 4: 2}})
	got := Apply(d, frame, []int32{1, 2, 3, 4})
	if !slices.Equal(got.Selected, []int32{2, 4}) {
		t.Fatalf("selected = %v", got.Selected)
	}
	last := got.Steps[len(got.Steps)-1]
	if last.Kind != KindRank || last.Invalid != 1 || last.Remaining != 2 || last.SIDs != nil {
		t.Fatalf("rank step = %+v", last)
	}
	raw, _ := json.Marshal(got)
	if strings.Contains(string(raw), `"sids"`) && !strings.Contains(string(raw), `"selected"`) {
		t.Fatalf("json = %s", raw)
	}
	// empty survivors encode as [] not null
	empty := Apply(Definition{Steps: []Step{{Name: "a", Expr: "x"}}}, frameOf(map[string]map[int32]float64{"screen_a": {1: 0}}), []int32{1})
	raw, _ = json.Marshal(empty)
	if !strings.Contains(string(raw), `"selected":[]`) {
		t.Fatalf("empty selection json = %s", raw)
	}
}

func TestValidate(t *testing.T) {
	ok := Definition{Steps: []Step{{Name: "a", Expr: "x"}}}
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, d := range map[string]Definition{
		"empty":        {},
		"bad name":     {Steps: []Step{{Name: "A b", Expr: "x"}}},
		"reserved":     {Steps: []Step{{Name: "rank", Expr: "x"}}},
		"repeat":       {Steps: []Step{{Name: "a", Expr: "x"}, {Name: "a", Expr: "y"}}},
		"no expr":      {Steps: []Step{{Name: "a"}}},
		"rank no top":  {Rank: &Rank{Expr: "r"}},
		"top no rank":  {Steps: []Step{{Name: "a", Expr: "x"}}, Top: 3},
		"negative top": {Rank: &Rank{Expr: "r"}, Top: -1},
		"rank no expr": {Rank: &Rank{}, Top: 1},
		"bad order":    {Rank: &Rank{Expr: "r", Order: "up"}, Top: 1},
	} {
		if err := d.Validate(); err == nil {
			t.Fatalf("%s: want an error", name)
		}
	}
	d := Definition{Steps: []Step{{Name: "a", Expr: "x"}}, Rank: &Rank{Expr: "r"}, Top: 1}
	if got := d.Columns(); !slices.Equal(got, []string{"screen_a", "screen_rank"}) {
		t.Fatalf("columns = %v", got)
	}
	if out := d.Outputs(); out["screen_a"] != "x" || out["screen_rank"] != "r" {
		t.Fatalf("outputs = %v", out)
	}
}
