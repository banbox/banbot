package catalog

import (
	"context"
	"testing"

	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm/ormtest"
)

// Two storage-less runtimes of one process share a sid allocator: the second must reuse the sid the first
// reserved for an instrument instead of failing to register it.
func TestSyncMarketsSharesReservedSIDsAcrossCatalogs(t *testing.T) {
	allocator := NewSIDAllocatorForNamespace("")
	sync := func() int32 {
		venue := ormtest.NewMarketVenue("fxa", "", ormtest.StockAt("AAA", "XNAS", 0.01, "America/New_York"))
		markets := exgmarket.MarketsOf(venue)
		catalog := NewCatalogWithAllocatorForVenue(allocator, "fxa")
		catalog.BindMarkets(markets)
		if _, err := catalog.SyncMarkets(context.Background(), markets, MarketSyncOptions{}); err != nil {
			t.Fatalf("SyncMarkets: %v", err)
		}
		ins, err := catalog.Resolve("AAA")
		if err != nil {
			t.Fatalf("Resolve: %v", err)
		}
		return ins.ID
	}
	first, second := sync(), sync()
	if first <= 0 || first != second {
		t.Fatalf("sids = %d, %d; want one shared positive sid", first, second)
	}
}
