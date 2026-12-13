package catalog

import (
	"testing"

	"github.com/banbox/banbot/orm"
)

// A catalog holds instruments of every kind (and scope) at once: loading stored rows caches all of them and
// advances the shared SID allocator past the largest sid.
func TestCacheExgSymbolsForStateCachesEveryKindAndFencesSID(t *testing.T) {
	allocator := NewSIDAllocatorForNamespace("")
	state := NewCatalogWithAllocatorForVenue(allocator, "binance")
	items := []*orm.Instrument{
		{ID: 17, Scope: "binance", Kind: orm.KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"},
		{ID: 41, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"},
		{ID: 23, Scope: "XNAS", Asset: "stock", Kind: orm.KindSpot, Symbol: "AAPL", Base: "AAPL", Quote: "USD"},
	}

	if err := cacheExgSymbolsForState(state, items); err != nil {
		t.Fatal(err)
	}
	if got := state.Get("binance", "BTC/USDT:USDT"); got == nil || got.ID != 17 {
		t.Fatalf("linear symbol = %+v, want sid 17", got)
	}
	if got := state.Get("binance", "ETH/USDT"); got == nil || got.ID != 41 {
		t.Fatalf("spot symbol = %+v, want sid 41", got)
	}
	if got := state.Get("XNAS", "AAPL"); got == nil || got.ID != 23 {
		t.Fatalf("instrument of another scope = %+v, want sid 23", got)
	}
	if got := NewCatalogWithAllocator(allocator).NextSID(); got != 42 {
		t.Fatalf("SID after loaded catalog = %d, want 42", got)
	}
}
