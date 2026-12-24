package live

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
)

// The preview names the currency of its notional and profit and the units of price and quantity.
func TestOrderClosePreviewNamesLinearUnits(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.Symbols = catalog.NewCatalogForVenue("units-test")
	ins := &orm.Instrument{ID: 11, Scope: "units-test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	if err := deps.Symbols.SetInstruments([]*orm.Instrument{ins}); err != nil {
		t.Fatal(err)
	}
	deps.Market = marketstate.NewMarketState()
	deps.Market.Prices.SetBarPriceAt(deps.Clock.TimeMS(), ins, 55000)
	deps.Trading.SetOrderManager("acc", &opsAPITestManager{})
	open, lock := deps.Orders.GetOpenODs("acc")
	lock.Lock()
	open[1] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1, Symbol: ins.Symbol, Status: ormo.InOutStatusFullEnter},
		Enter: &ormo.ExOrder{Filled: 2, Average: 50000}}
	lock.Unlock()
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	RegisterBotAPI(app, deps)

	code, body := doReq(t, app, http.MethodGet, "/close_preview?source=bot&order_id=all", "")
	var out struct {
		Items []map[string]any `json:"items"`
	}
	if code != http.StatusOK || json.Unmarshal([]byte(body), &out) != nil || len(out.Items) != 1 {
		t.Fatalf("%d %s", code, body)
	}
	row := out.Items[0]
	if row["currency"] != "USDT" || row["price_currency"] != "USDT" || row["quantity_unit"] != "BTC" {
		t.Fatalf("units: %s", body)
	}
}
