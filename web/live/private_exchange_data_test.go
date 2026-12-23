package live

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/testkit"
	"github.com/banbox/banexg"
	"github.com/gofiber/fiber/v2"
)

func TestPrivateExchangeDataCapability(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	for _, hub := range []bool{false, true} {
		if hub {
			// No client is needed to determine where the credentials are held.
			deps.HubOrderBridge = &biz.HubOrderBridgeConfig{}
		}
		app := fiber.New()
		RegisterBotAPI(app, deps)
		code, body := doReq(t, app, http.MethodGet, "/private_exchange_data", "")
		if code != 200 || strings.Contains(body, `"hub_credentials_required":true`) != hub {
			t.Fatalf("hub=%v: status %d, body %s", hub, code, body)
		}
		req, _ := http.NewRequest(http.MethodGet, "http://example.test/private_exchange_data", nil)
		req.Header.Set("X-Account", "other")
		response, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusForbidden {
			t.Fatalf("other account status %d", response.StatusCode)
		}
	}
}

// exchangeReader is a paper adapter that also answers the dashboard's exchange reads, as the banexg adapter of a
// Hub account does with the account's credentials.
type exchangeReader struct{ *testkit.PaperAdapter }

func (exchangeReader) ReadExchangeData(_ context.Context, r core.ExchangeDataRequest) (json.RawMessage, error) {
	switch r.Kind {
	case core.ExchangeDataOrders:
		return json.Marshal([]*banexg.Order{{ID: "venue-1", Symbol: r.Symbol, Timestamp: 1}})
	case core.ExchangeDataPositions:
		return json.Marshal([]*banexg.Position{{Symbol: "BTC/USDT:USDT", Contracts: 2}})
	case core.ExchangeDataIncomes:
		return json.Marshal([]*banexg.Income{{IncomeType: r.IncomeType, Income: 1.5, Time: max(r.SinceMS, 10)}})
	}
	return json.Marshal(true)
}

// A robot whose account lives in a Hub reads the exchange orders, positions and incomes through that Hub.
func TestPrivateExchangeDataThroughTheHub(t *testing.T) {
	ctx := context.Background()
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	deps.Core.SetEnv(core.EnvProd)
	dir := t.TempDir()
	key := ledger.AccountKey{VenueSessionIdentity: "dashboard", Account: "acc", SettlementDomain: "USDT"}
	registry := &account.AccountRegistry{}
	owner, err := registry.Acquire(key)
	if err != nil {
		t.Fatal(err)
	}
	paper, err := testkit.NewPaperAdapter(dnum.NewFromInt(1000), dnum.Zero, dnum.Zero)
	if err != nil {
		t.Fatal(err)
	}
	service, err := account.NewSharedAccount(owner, account.SharedExecutionOptions{
		StorePath: filepath.Join(dir, "ledger.db"), SenderLeaseDir: dir, Adapter: exchangeReader{paper}, AuthoritativeSnapshot: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { registry.Close(); _ = service.Close() })
	hub, err := testkit.NewHub(func(context.Context, testkit.HubAccountRegistration) (testkit.HubAccountBinding, error) {
		return testkit.HubAccountBinding{Account: service, Shutdown: func() error { return nil }}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hub.Close() })
	if err := hub.Register(ctx, testkit.HubAccountRegistration{Account: key, Env: "prod", Configuration: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	deps.HubOrderBridge = &biz.HubOrderBridgeConfig{Account: key, Client: testkit.NewLocalHubPort(hub)}
	app := fiber.New()
	RegisterBotAPI(app, deps)
	for path, want := range map[string]string{
		"/private_exchange_data":                 `"hub_credentials_required":false`,
		"/exchange_orders?symbol=BTC/USDT:USDT":  `"venue-1"`,
		"/exchange_positions":                    `"contracts":2`,
		"/incomes?type=REALIZED_PNL&start_ms=10": `"REALIZED_PNL"`,
	} {
		if code, body := doReq(t, app, http.MethodGet, path, ""); code != http.StatusOK || !strings.Contains(body, want) {
			t.Errorf("%s: %d %s", path, code, body)
		}
	}
}
