package live

import (
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/live/orders"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
)

type closePreviewExchange struct {
	banexg.Venue
	calls       int
	lastAccount any
}

func (e *closePreviewExchange) FetchPositions(_ []string, params map[string]interface{}) ([]*banexg.Position, *errs.Error) {
	e.calls++
	e.lastAccount = params[banexg.ParamAccount]
	return []*banexg.Position{
		{Symbol: "A/USDT", Side: "long", Contracts: 4, Notional: 400, UnrealizedPnl: 32},
		{Symbol: "A/USDT", Side: "short", Contracts: 2},
	}, nil
}

func TestOrderClosePreviewAccountScopeAndTargets(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.Accounts.Map()["other"] = &config.AccountConfig{}
	deps.Config = config.NewSpec(&config.Config{
		Accounts: deps.AccountConfigs(),
		APIServer: &config.APIServerConfig{Users: []*config.UserConfig{
			{Username: "operator", AccRoles: map[string]string{"acc": "admin"}},
		}},
	})
	exchange := &closePreviewExchange{}
	bindTestMarket(deps, exchange, "acc", "other")
	deps.Trading.SetOrderManager("acc", &opsAPITestManager{})
	open, lock := deps.Orders.GetOpenODs("acc")
	lock.Lock()
	open[18] = &ormo.InOutOrder{
		IOrder: &ormo.IOrder{ID: 18, Symbol: "A/USDT", Status: ormo.InOutStatusPartExit},
		Enter:  &ormo.ExOrder{Filled: 5}, Exit: &ormo.ExOrder{Filled: 2},
	}
	open[19] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 19, Symbol: "A/USDT", Status: ormo.InOutStatusFullExit}}
	lock.Unlock()
	const secret = "close-preview-test"
	token, err := access.CreateAuthToken("operator", secret, 1)
	if err != nil {
		t.Fatal(err)
	}
	h := newAPIHandlers(deps)
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	h.RegApiBiz(app.Group("/api/bot", h.AuthMiddleware(secret)))

	request := func(query, account, token string, wantCode int) []orders.CloseImpact {
		t.Helper()
		req := httptest.NewRequest("GET", "/api/bot/close_preview?"+query, nil)
		req.Header.Set("X-Account", account)
		if token != "" {
			req.Header.Set("X-Authorization", "Bearer "+token)
		}
		res, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != wantCode {
			t.Fatalf("%s = %d, want %d", query, res.StatusCode, wantCode)
		}
		if wantCode != 200 {
			return nil
		}
		var body struct {
			Account string               `json:"account"`
			Items   []orders.CloseImpact `json:"items"`
		}
		if err := json.NewDecoder(res.Body).Decode(&body); err != nil || body.Account != account {
			t.Fatalf("preview response: %+v, %v", body, err)
		}
		return body.Items
	}

	request("source=bot&order_id=all", "acc", "", 401)
	request("source=position&symbol=all", "other", token, 403)
	request("source=bot&order_id=0", "acc", token, 400)
	request("source=bot&order_id=19", "acc", token, 404)
	if exchange.calls != 0 {
		t.Fatal("rejected queries reached exchange")
	}
	for _, id := range []string{"all", "18"} {
		rows := request("source=bot&order_id="+id, "acc", token, 200)
		if len(rows) != 1 || rows[0].OrderID != "18" || rows[0].Quantity == nil ||
			*rows[0].Quantity != 3 || rows[0].Notional != nil || rows[0].PnL != nil {
			t.Fatalf("unexpected bot preview: %+v", rows)
		}
	}
	rows := request("source=position&symbol=A%2FUSDT&side=long&amount=1", "acc", token, 200)
	if len(rows) != 1 || rows[0].Notional == nil || *rows[0].Notional != 100 ||
		rows[0].PnL == nil || *rows[0].PnL != 8 || exchange.lastAccount != "acc" {
		t.Fatalf("unexpected partial position preview: %+v", rows)
	}
	request("source=position&symbol=A%2FUSDT&side=short&amount=3", "acc", token, 409)
	rows = request("source=position&symbol=all", "acc", token, 200)
	if len(rows) != 2 || rows[1].Notional != nil || rows[1].PnL != nil || open[18].Exit.Filled != 2 {
		t.Fatalf("unexpected full position preview or order mutation: %+v", rows)
	}
}

func TestOrderClosePreviewUsesRemainingShortQuantityAtMark(t *testing.T) {
	order := &ormo.InOutOrder{
		IOrder: &ormo.IOrder{ID: 7, Short: true, Profit: 500},
		Enter:  &ormo.ExOrder{Filled: 3, Average: 100}, Exit: &ormo.ExOrder{Filled: 1},
	}
	snapshot, ok := orders.SnapshotCloseOrder(order, 7)
	if !ok {
		t.Fatal("no close snapshot")
	}
	impact := snapshot.AtMark(95, 10)
	if impact.Quantity == nil || *impact.Quantity != 2 || impact.Notional == nil ||
		*impact.Notional != 1900 || impact.PnL == nil || *impact.PnL != 100 {
		t.Fatalf("unexpected short close impact: %+v", impact)
	}
	impact = snapshot.AtMark(100, 1)
	if impact.PnL == nil || *impact.PnL != 0 {
		t.Fatalf("known zero P&L was lost: %+v", impact)
	}
}

func (e *closePreviewExchange) FetchAccountPositions(symbols []string, params map[string]interface{}) ([]*banexg.Position, *errs.Error) {
	return e.FetchPositions(symbols, params)
}
