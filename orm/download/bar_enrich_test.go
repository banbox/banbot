package download

import (
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/storage"
)

// Without a catalog market the download names no market type: the venue's default applies.
func TestDownloadMarketTypeWithoutBoundMarket(t *testing.T) {
	ins := &orm.Instrument{ID: 1, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT"}
	var none *storage.Queries
	if got := On(none).downloadMarketType(ins); got != "" {
		t.Fatalf("nil query: %q", got)
	}
	if got := On((&storage.Queries{SymbolSrc: catalog.NewCatalogForVenue("binance")})).downloadMarketType(ins); got != "" {
		t.Fatalf("catalog without markets: %q", got)
	}
}
