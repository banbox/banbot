package entry

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

type layerVenue struct {
	banexg.Venue
	hedge bool
}

func (v layerVenue) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketLinear}
}
func (v layerVenue) GetExg() *banexg.Exchange {
	return &banexg.Exchange{ExgInfo: v.Info(), PositionModes: banexg.PositionModeCaps{Hedge: v.hedge}}
}

// The account's effective position mode shapes its contracts: hedge makes the margined instruments two-sided (only
// on a venue that trades a hedge account), one-way and spot instruments are left to their rule profile.
func TestPositionModeLayer(t *testing.T) {
	perp := &orm.Instrument{Kind: orm.KindPerp}
	for _, c := range []struct {
		name      string
		effective string
		venue     banexg.Venue
		ins       *orm.Instrument
		want      bool
	}{
		{"hedge perp", banexg.PosModeHedge, layerVenue{hedge: true}, perp, true},
		{"hedge future", banexg.PosModeHedge, layerVenue{hedge: true}, &orm.Instrument{Kind: orm.KindFuture}, true},
		{"one-way perp", banexg.PosModeOneWay, layerVenue{hedge: true}, perp, false},
		{"hedge spot", banexg.PosModeHedge, layerVenue{hedge: true}, &orm.Instrument{Kind: orm.KindSpot}, false},
		{"hedge on a venue that does not declare hedge", banexg.PosModeHedge, layerVenue{}, perp, false},
		{"no instrument", banexg.PosModeHedge, layerVenue{hedge: true}, nil, false},
	} {
		if got := positionModeLayer(c.effective, c.venue, c.ins) != nil; got != c.want {
			t.Fatalf("%s: layer %v, want %v", c.name, got, c.want)
		}
	}
	// the layer reaches the hub's override text, so the hub host derives the same two-sided instrument
	if got := marketRuleOverride(nil, perp, hedgePatch).String(); !strings.Contains(got, "hedge") {
		t.Fatalf("override %q does not carry the hedge layer", got)
	}
	if got := marketRuleOverride(nil, perp, nil).String(); strings.Contains(got, "hedge") {
		t.Fatalf("override %q carries a hedge layer without one", got)
	}
}
