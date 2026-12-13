package catalog

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
)

// A catalog is not tied to one market type any more: the spot and the contract instrument of one venue live
// side by side (the old single-market state rejected the auxiliary market).
func TestCatalogHoldsSpotAndContractOfOneVenue(t *testing.T) {
	state := NewCatalogForVenue("binance")
	if err := state.CacheChecked(&orm.Instrument{
		ID: 1, Scope: "binance", Kind: orm.KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT",
	}); err != nil {
		t.Fatalf("cache linear symbol failed: %v", err)
	}
	if err := state.CacheChecked(&orm.Instrument{
		ID: 2, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
	}); err != nil {
		t.Fatalf("cache spot symbol failed: %v", err)
	}
	if got, err := state.Resolve("BTC/USDT"); err != nil || got == nil || got.ID != 2 || got.Kind != orm.KindSpot {
		t.Fatalf("Resolve(BTC/USDT) = %+v, %v", got, err)
	}
	if got, err := state.Resolve("BTC/USDT:USDT"); err != nil || got == nil || got.ID != 1 || !got.IsContract() {
		t.Fatalf("Resolve(BTC/USDT:USDT) = %+v, %v", got, err)
	}
	if _, err := state.Resolve("ETH/USDT"); err == nil {
		t.Fatal("expected uncached symbol lookup to fail")
	}
	// a sid cannot be cached for a second identity
	err := state.CacheChecked(&orm.Instrument{ID: 2, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT"})
	if err == nil || !strings.Contains(err.Error(), "already cached for instrument") {
		t.Fatalf("expected sid reuse for another identity to fail, got %v", err)
	}
}
