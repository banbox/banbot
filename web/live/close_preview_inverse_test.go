package live

import (
	"encoding/json"
	"math"
	"net/http/httptest"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/live/access"
	"github.com/gofiber/fiber/v2"

	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/live/orders"
)

// The close preview of a coin-margined bot order states its notional and estimated profit in the settlement coin.
func TestOrderClosePreviewInverseLedger(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.Symbols = catalog.NewCatalogForVenue("inv-test")
	ins := &orm.Instrument{ID: 11, Scope: "inv-test", Kind: orm.KindPerp, Symbol: "BTC/USD:BTC", Base: "BTC", Quote: "USD", Settle: "BTC", Inverse: true}
	if err := deps.Symbols.SetInstruments([]*orm.Instrument{ins}); err != nil {
		t.Fatal(err)
	}
	deps.Market = marketstate.NewMarketState()
	deps.Market.Prices.SetBarPriceAt(deps.Clock.TimeMS(), ins, 55000)
	deps.Trading.SetOrderManager("acc", &opsAPITestManager{})
	open, lock := deps.Orders.GetOpenODs("acc")
	lock.Lock()
	for id, short := range map[int64]bool{1: false, 2: true} {
		od := &ormo.InOutOrder{
			IOrder: &ormo.IOrder{ID: id, Symbol: ins.Symbol, Short: short, Status: ormo.InOutStatusFullEnter},
			Enter:  &ormo.ExOrder{Filled: 10, Average: 50000},
		}
		od.SetLedger(&ormo.OrderLedger{Currency: "BTC", Multiplier: 100, Inverse: true})
		open[id] = od
	}
	lock.Unlock()
	deps.Config = config.NewSpec(&config.Config{
		Accounts: deps.AccountConfigs(),
		APIServer: &config.APIServerConfig{Users: []*config.UserConfig{
			{Username: "operator", AccRoles: map[string]string{"acc": "admin"}},
		}},
	})
	const secret = "close-preview-inverse"
	token, err := access.CreateAuthToken("operator", secret, 1)
	if err != nil {
		t.Fatal(err)
	}
	h := newAPIHandlers(deps)
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	h.RegApiBiz(app.Group("/api/bot", h.AuthMiddleware(secret)))
	req := httptest.NewRequest("GET", "/api/bot/close_preview?source=bot&order_id=all", nil)
	req.Header.Set("X-Account", "acc")
	req.Header.Set("X-Authorization", "Bearer "+token)
	res, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var body struct {
		Items []struct {
			orders.CloseImpact
			Currency string `json:"currency"`
		} `json:"items"`
	}
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil || len(body.Items) != 2 {
		t.Fatalf("status %d items %+v: %v", res.StatusCode, body.Items, err)
	}
	out := body.Items
	long, short := 1000/50000.0-1000/55000.0, -(1000/50000.0 - 1000/55000.0)
	for i, want := range []float64{long, short} {
		row := out[i]
		if row.Notional == nil || math.Abs(*row.Notional-1000/55000.0) > 1e-12 ||
			row.PnL == nil || math.Abs(*row.PnL-want) > 1e-12 || row.Currency != "BTC" {
			t.Fatalf("row %d: notional=%v pnl=%v currency=%q", i, row.Notional, row.PnL, row.Currency)
		}
	}
}
