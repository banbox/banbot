package download

import (
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
)

func TestNeedsListDiscovery(t *testing.T) {
	tried := map[int32]bool{2: true}
	cases := []struct {
		name string
		v    *orm.Instrument
		want bool
	}{
		{"nil", nil, false},
		{"unknown listing", &orm.Instrument{ID: 1}, true},
		{"listing known", &orm.Instrument{ID: 1, ListMs: 5}, false},
		{"already tried", &orm.Instrument{ID: 2}, false},
	}
	for _, c := range cases {
		if got := needsListDiscovery(c.v, tried); got != c.want {
			t.Fatalf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}

func TestClaimListCandidatesMarksTriedAndClones(t *testing.T) {
	state := catalog.NewCatalog()
	a := &orm.Instrument{ID: 1, Symbol: "A/USDT"}
	b := &orm.Instrument{ID: 2, Symbol: "B/USDT", ListMs: 9}
	c := &orm.Instrument{ID: 3, Symbol: "C/USDT"}
	got := claimListCandidates(state, map[int32]*orm.Instrument{1: a, 2: b}, []*orm.Instrument{c, nil})
	ids := map[int32]bool{}
	for _, v := range got {
		ids[v.ID] = true
		if v == a || v == c {
			t.Fatal("candidates must be clones, the caller's instruments are never mutated")
		}
	}
	if len(got) != 2 || !ids[1] || !ids[3] {
		t.Fatalf("candidates = %v, want ids 1 and 3", ids)
	}
	if !state.TryListIDs[1] || !state.TryListIDs[3] || state.TryListIDs[2] {
		t.Fatalf("tried marks = %v", state.TryListIDs)
	}
	// a second claim finds nothing left to discover
	if again := claimListCandidates(state, map[int32]*orm.Instrument{1: a}, []*orm.Instrument{c}); len(again) != 0 {
		t.Fatalf("second claim = %d candidates, want 0", len(again))
	}
}
