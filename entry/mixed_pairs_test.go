package entry

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
)

func TestMixedPairList(t *testing.T) {
	got := mixedPairList([]config.AccountPair{{Symbol: "A"}, {Symbol: "B"}, {Symbol: "C"}}, nil)
	if !slices.Equal(got, []string{"A", "B", "C"}) {
		t.Fatalf("got %v", got)
	}
	bound := map[int32]*orm.Instrument{1: {Symbol: "Z"}, 2: {Symbol: "Y"}}
	if got := mixedPairList(nil, bound); !slices.Equal(got, []string{"Y", "Z"}) {
		t.Fatalf("fallback to bound symbols: %v", got)
	}
}
