package live

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/web/base"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/live/dashboard"
	"github.com/gofiber/fiber/v2"
)

const paletteTestSecret = "palette-test-secret"

func paletteTestAPI(t *testing.T, deps *biz.RuntimeDeps) *fiber.App {
	t.Helper()
	deps.Config = config.NewSpec(&config.Config{
		Accounts: deps.AccountConfigs(),
		APIServer: &config.APIServerConfig{
			Users: []*config.UserConfig{
				{Username: "reader", AccRoles: map[string]string{"acc": "read"}},
				{Username: "multi", AccRoles: map[string]string{"acc": "read", "other": "read"}},
				{Username: "noroles"},
			},
		},
	})
	app := fiber.New()
	h := newAPIHandlers(deps)
	h.RegApiBiz(app.Group("/api/bot", h.AuthMiddleware(paletteTestSecret)))
	return app
}

func paletteTestRequest(t *testing.T, app *fiber.App, token, account, query string, status int) *http.Response {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/bot/palette?q="+url.QueryEscape(query), nil)
	if token != "" {
		req.Header.Set("X-Authorization", "Bearer "+token)
	}
	if account != "" {
		req.Header.Set("X-Account", account)
	}
	res := wp12Request(t, app, req)
	t.Cleanup(func() { res.Body.Close() })
	if res.StatusCode != status {
		t.Fatalf("account %q query %q: got HTTP %d, want %d", account, query, res.StatusCode, status)
	}
	return res
}

func paletteTestToken(t *testing.T, user string) string {
	t.Helper()
	token, err := access.CreateAuthToken(user, paletteTestSecret, 1)
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func TestPaletteRouteAuthorization(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	app := paletteTestAPI(t, deps)
	reader := paletteTestToken(t, "reader")
	for _, tc := range []struct {
		name, token, account string
		status               int
	}{
		{"missing JWT", "", "acc", http.StatusUnauthorized},
		{"invalid JWT", "invalid", "acc", http.StatusUnauthorized},
		{"unknown user", paletteTestToken(t, "unknown"), "acc", http.StatusUnauthorized},
		{"missing role map", paletteTestToken(t, "noroles"), "acc", http.StatusForbidden},
		{"missing account", reader, "", http.StatusBadRequest},
		{"unauthorized account", reader, "other", http.StatusForbidden},
		{"account unavailable on robot", paletteTestToken(t, "multi"), "other", http.StatusForbidden},
		{"authorized account", reader, "acc", http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			paletteTestRequest(t, app, tc.token, tc.account, "", tc.status)
		})
	}

	embedded := fiber.New()
	embedded.Use(func(c *fiber.Ctx) error {
		c.Locals("user", "reader")
		c.Locals("accounts", map[string]string{"acc": "read"})
		return c.Next()
	})
	RegisterBotAPI(embedded.Group("/api/bot"), deps)
	paletteTestRequest(t, embedded, "", "acc", "", http.StatusUnauthorized)
}

func TestPaletteScopedLiteralSearch(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.Core.SetMode(core.ModeLive)
	deps.Core.SetEnv(core.EnvProd)
	deps.Strategies = engine.NewState()
	deps.Symbols = catalog.NewCatalogForVenue("test")
	job := &strat.StratJob{}
	deps.Strategies.SetJobMap("acc", testJobKey(deps.Symbols, "test", "BTC/USD:USD", "1m"), map[string]*strat.StratJob{"Trend": job, "ignored": nil})
	deps.Strategies.SetJobMap("acc", testJobKey(deps.Symbols, "test", "BTC/USD:USD", "5m"), map[string]*strat.StratJob{"Signal": job})
	deps.Strategies.SetJobMap("acc", testJobKey(deps.Symbols, "test", "EMPTY/USD", "1m"), nil)
	deps.Strategies.SetInfoJobMap("acc", "SIDE/USD_1m", job)
	deps.Strategies.SetJobMap("other", testJobKey(deps.Symbols, "test", "OTHER/USD", "1m"), map[string]*strat.StratJob{"secret": job})
	app := paletteTestAPI(t, deps)
	token := paletteTestToken(t, "multi")

	for _, tc := range []struct {
		query string
		want  []dashboard.PaletteItem
	}{
		{" \t ", []dashboard.PaletteItem{{Kind: "account", Label: "acc"}}},
		{" AcC ", []dashboard.PaletteItem{{Kind: "account", Label: "acc"}}},
		{" bTc/Usd ", []dashboard.PaletteItem{
			{Kind: "job", Label: "Signal BTC/USD:USD 5m", Pair: "BTC/USD:USD", Timeframe: "5m", Strategy: "Signal"},
			{Kind: "job", Label: "Trend BTC/USD:USD 1m", Pair: "BTC/USD:USD", Timeframe: "1m", Strategy: "Trend"},
			{Kind: "symbol", Label: "BTC/USD:USD", Pair: "BTC/USD:USD"},
		}},
		{"1M", []dashboard.PaletteItem{
			{Kind: "job", Label: "Trend BTC/USD:USD 1m", Pair: "BTC/USD:USD", Timeframe: "1m", Strategy: "Trend"},
		}},
		{"other", []dashboard.PaletteItem{}},
		{"secret", []dashboard.PaletteItem{}},
		{"side", []dashboard.PaletteItem{}},
		{"empty", []dashboard.PaletteItem{}},
		{"../../etc/passwd", []dashboard.PaletteItem{}},
		{"%2e%2e%2f", []dashboard.PaletteItem{}},
		{"$(id); cat /etc/passwd", []dashboard.PaletteItem{}},
		{"' OR 1=1 --", []dashboard.PaletteItem{}},
		{".*", []dashboard.PaletteItem{}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			res := paletteTestRequest(t, app, token, "acc", tc.query, http.StatusOK)
			if got := res.Header.Get(fiber.HeaderCacheControl); got != "no-store" {
				t.Fatalf("Cache-Control = %q, want no-store", got)
			}
			var payload base.PaletteOut
			if err := json.NewDecoder(res.Body).Decode(&payload); err != nil {
				t.Fatal(err)
			}
			if payload.Data == nil || !slices.Equal(payload.Data, tc.want) {
				t.Fatalf("items = %#v, want %#v", payload.Data, tc.want)
			}
			if payload.Capabilities == nil || *payload.Capabilities != (base.PaletteCapabilities{Logs: true, Config: true, Rebate: true, Tools: true}) {
				t.Fatalf("capabilities = %+v", payload.Capabilities)
			}
		})
	}
}

func TestPaletteLimitAndPrivatePageCapabilities(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.Strategies = engine.NewState()
	deps.Symbols = catalog.NewCatalogForVenue("test")
	members := make(map[string]*strat.StratJob)
	for i := dashboard.PaletteLimit + 2; i >= 0; i-- {
		members[fmt.Sprintf("job%02d", i)] = &strat.StratJob{}
	}
	deps.Strategies.SetJobMap("acc", testJobKey(deps.Symbols, "test", "BTC/USD", "1m"), members)
	token := paletteTestToken(t, "reader")
	for _, tc := range []struct {
		name, environment string
		hub, unbound      bool
	}{
		{name: "dry run", environment: core.RunEnvDryRun},
		{name: "Hub", hub: true},
		{name: "unbound data runtime", unbound: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			deps.Core.SetEnv(core.ParseEnv(tc.environment))
			deps.HubOrderBridge = nil
			deps.Core.SetMode(core.ModeLive)
			if tc.hub {
				deps.HubOrderBridge = &biz.HubOrderBridgeConfig{}
			}
			if tc.unbound {
				deps.Core.SetMode(core.ModeData)
			}
			res := paletteTestRequest(t, paletteTestAPI(t, deps), token, "acc", "job", http.StatusOK)
			var payload base.PaletteOut
			if err := json.NewDecoder(res.Body).Decode(&payload); err != nil {
				t.Fatal(err)
			}
			if payload.Capabilities == nil || *payload.Capabilities != (base.PaletteCapabilities{Logs: true, Config: true}) {
				t.Fatalf("capabilities = %+v", payload.Capabilities)
			}
			if len(payload.Data) != dashboard.PaletteLimit {
				t.Fatalf("got %d items, want %d", len(payload.Data), dashboard.PaletteLimit)
			}
			for i, item := range payload.Data {
				if want := fmt.Sprintf("job%02d", i); item.Strategy != want {
					t.Fatalf("item %d strategy = %q, want %q", i, item.Strategy, want)
				}
			}
		})
	}
}
