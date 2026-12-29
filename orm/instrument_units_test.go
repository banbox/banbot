package orm

import "testing"

// A row stored with the venue contract size of a base-unit market reads with multiplier 1.
func TestNormalizeReadsBaseUnitMultiplier(t *testing.T) {
	for _, c := range []struct {
		ins  Instrument
		want float64
	}{
		{Instrument{Kind: KindPerp, Multiplier: 0.01}, 1},
		{Instrument{Kind: KindPerp, Inverse: true, Multiplier: 100}, 100},
		{Instrument{Kind: KindFuture, Asset: "future", Multiplier: 10}, 10},
		{Instrument{Kind: KindOption, Multiplier: 1000}, 1},
		{Instrument{Kind: KindOption, Inverse: true, Multiplier: 0.01}, 1},
		{Instrument{Kind: KindOption, Asset: "future", Multiplier: 10}, 10},
	} {
		c.ins.Normalize()
		if c.ins.Multiplier != c.want {
			t.Errorf("%+v", c.ins)
		}
	}
}
