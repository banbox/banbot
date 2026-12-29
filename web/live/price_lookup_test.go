package live

import (
	"testing"

	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/web/live/common"
)

// A plain symbol (no `market@` prefix) used to look up market "" and always failed, so strategy jobs showed a
// price of 0 and close previews had no notional.
func TestPriceResolvesPlainSymbol(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.Symbols = catalog.NewCatalogForVenue("price-test")
	ins := &orm.Instrument{ID: 10, Scope: "price-test", Kind: orm.KindSpot, Symbol: "OWNED/USDT", Base: "OWNED", Quote: "USDT"}
	if err := deps.Symbols.SetInstruments([]*orm.Instrument{ins}); err != nil {
		t.Fatal(err)
	}
	deps.Market = marketstate.NewMarketState()
	deps.Market.Prices.SetBarPriceAt(deps.Clock.TimeMS(), ins, 12.5)
	core := &common.Core{Deps: deps}
	if got := core.Price("OWNED/USDT"); got != 12.5 {
		t.Fatalf("Price = %v, want 12.5", got)
	}
}
