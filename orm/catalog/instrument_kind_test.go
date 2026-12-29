package catalog

import (
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
)

// A venue table never moves a sid with stored series to another market, but every other fact still follows it.
func TestMergeVenueFactsKeepsMarketType(t *testing.T) {
	stored := func(int32) bool { return true }
	want := &orm.Instrument{Symbol: "XRP/USDT", Scope: "binance", Kind: orm.KindSpot, Quote: "USDT", Tick: 0.0001}
	for _, cur := range []*orm.Instrument{
		{ID: 1309, Symbol: "XRP/USDT", Scope: "binance", Kind: orm.KindPerp, Settle: "USDT"},
		{ID: 1309, Symbol: "XRP/USDT", Scope: "binance", Kind: orm.KindPerp, Settle: "USDT", Quote: "USDT", Tick: 0.001},
	} {
		got := mergeVenueFacts(cur, want, stored)
		// no trading rule of the other market is taken; what is market independent fills the blanks
		if got.ID != 1309 || got.Kind != orm.KindPerp || got.Settle != "USDT" || got.Tick != cur.Tick || got.Quote != "USDT" {
			t.Fatalf("kind %s became %+v", cur.Kind, got)
		}
	}
	perpCur := &orm.Instrument{ID: 1310, Symbol: "XRP/USDT", Scope: "binance", Kind: orm.KindPerp, Settle: "USDT", Quote: "USDT",
		Tick: 0.001, Lot: 1, MinQty: 1, Maker: 0.0002, Product: "XRP", Status: "trading", CalendarID: "24x7", TZ: "UTC",
		Rules: orm.InsRules{MinNotional: 5}}
	spot := &orm.Instrument{Symbol: "XRP/USDT", Scope: "binance", Kind: orm.KindSpot, Quote: "USDT", Tick: 0.0001, Lot: 0.1,
		MinQty: 0.1, Maker: 0.001, Status: "halt", CalendarID: "other", DelistMs: 1, Rules: orm.InsRules{MinNotional: 1}}
	if got := mergeVenueFacts(perpCur, spot, stored); !got.SameFacts(perpCur) {
		t.Fatalf("facts of the other market taken: %+v", got)
	}
	// a futures symbol carries no ':', so only its history can tell whether its type may be corrected
	cur := &orm.Instrument{ID: 9, Symbol: "ESZ6", Scope: "cme", Kind: orm.KindSpot, Tick: 1}
	future := &orm.Instrument{Symbol: "ESZ6", Scope: "cme", Kind: orm.KindFuture, Quote: "USD", Tick: 0.25, Multiplier: 50}
	if got := mergeVenueFacts(cur, future, stored); got.Kind != orm.KindSpot || got.Tick != 1 || got.Quote != "USD" {
		t.Fatalf("stored history moved: %+v", got)
	}
	if got := mergeVenueFacts(cur, future, func(int32) bool { return false }); got.Kind != orm.KindFuture || got.Multiplier != 50 {
		t.Fatalf("type not corrected: %+v", got)
	}
	// a row without facts that only defaulted to spot takes the contract its symbol names
	bare := &orm.Instrument{ID: 5, Symbol: "XRP/USDT:USDT", Scope: "binance", Kind: orm.KindSpot}
	perp := &orm.Instrument{Symbol: "XRP/USDT:USDT", Scope: "binance", Kind: orm.KindPerp, Quote: "USDT", Tick: 0.001}
	if got := mergeVenueFacts(bare, perp, stored); got.ID != 5 || got.Kind != orm.KindPerp {
		t.Fatalf("factless row not completed: %+v", got)
	}
}

// The stored series of a sid are read from the master's storage.
func TestStoredSeriesReadsCoverage(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		c, db := newMemCatalog(t, quest, "binance")
		db.SeriesSids = map[int32]bool{7: true}
		stored := c.storedSeries(t.Context(), nil)
		if !stored(7) || stored(8) {
			t.Fatalf("stored series: 7=%v 8=%v", stored(7), stored(8))
		}
	})
}

// Two rows of different markets under one symbol: the one whose market matches the symbol owns the identity.
func TestDuplicateIdentityPrefersMatchingMarket(t *testing.T) {
	c := NewCatalog()
	err := cacheExgSymbolsForState(c, []*orm.Instrument{
		{ID: 78001, Scope: "dup", Symbol: "XRP/USDT", Kind: orm.KindPerp},
		{ID: 78002, Scope: "dup", Symbol: "XRP/USDT", Kind: orm.KindSpot},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Get("dup", "XRP/USDT"); got == nil || got.ID != 78002 {
		t.Fatalf("identity owner = %+v", got)
	}
	if c.BySID(78001) == nil {
		t.Fatal("the other row must stay reachable by sid")
	}
}
