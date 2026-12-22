package rulemap

import (
	"testing"

	"github.com/banbox/banexg"
)

func TestQtyMultiplier(t *testing.T) {
	for _, c := range []struct {
		asset   string
		inverse bool
		size    float64
		want    float64
	}{
		{"", false, 0.01, 1},                 // base-unit linear swap
		{banexg.AssetCrypto, false, 1000, 1}, // stored instrument
		{"", false, 0, 0},                    // unknown stays unknown
		{"", true, 100, 100},                 // inverse: face value per contract
		{banexg.AssetFuture, false, 10, 10},  // lots
		{banexg.AssetForex, false, 100000, 100000},
		{banexg.AssetBond, false, 100, 100},
	} {
		if got := QtyMultiplier(c.asset, c.inverse, c.size); got != c.want {
			t.Errorf("QtyMultiplier(%q, %v, %v) = %v, want %v", c.asset, c.inverse, c.size, got, c.want)
		}
	}
}
