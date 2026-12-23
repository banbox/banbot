package catalog

import (
	"testing"

	"github.com/banbox/banbot/orm"
)

// A venue table never moves a sid to another market: its stored history belongs to the old one.
func TestMergeVenueFactsKeepsMarketType(t *testing.T) {
	want := &orm.Instrument{Symbol: "XRP/USDT", Scope: "binance", Kind: orm.KindSpot, Quote: "USDT", Tick: 0.0001}
	for _, cur := range []*orm.Instrument{
		{ID: 1309, Symbol: "XRP/USDT", Scope: "binance", Kind: orm.KindPerp},
		{ID: 1309, Symbol: "XRP/USDT", Scope: "binance", Kind: orm.KindPerp, Quote: "USDT", Tick: 0.001},
	} {
		if got := mergeVenueFacts(cur, want); got.ID != 1309 || !got.SameFacts(cur) {
			t.Fatalf("kind %s became %+v", cur.Kind, got)
		}
	}
	// a row without facts that only defaulted to spot takes the contract its symbol names
	bare := &orm.Instrument{ID: 5, Symbol: "XRP/USDT:USDT", Scope: "binance", Kind: orm.KindSpot}
	perp := &orm.Instrument{Symbol: "XRP/USDT:USDT", Scope: "binance", Kind: orm.KindPerp, Quote: "USDT", Tick: 0.001}
	if got := mergeVenueFacts(bare, perp); got.ID != 5 || got.Kind != orm.KindPerp {
		t.Fatalf("factless row not completed: %+v", got)
	}
}
