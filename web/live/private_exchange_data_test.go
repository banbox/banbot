package live

import (
	"net/http"
	"strings"
	"testing"

	"github.com/banbox/banbot/biz"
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
