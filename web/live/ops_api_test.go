package live

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	acct "github.com/banbox/banbot/biz/account"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/live/access"
	"github.com/gofiber/fiber/v2"
)

type opsAPITestManager struct{ acct.IOrderMgr }

func TestLiveOpsAuthenticationAndAccountRoles(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.Accounts.Map()["blocked"] = &config.AccountConfig{NoTrade: true}
	deps.Accounts.Map()["read-only"] = &config.AccountConfig{}
	deps.Trading.SetOrderManager("blocked", &opsAPITestManager{})
	deps.Trading.SetOrderManager("acc", &opsAPITestManager{})
	const secret = "ops-api-test"
	deps.Config = config.NewSpecWithDirs(&config.Config{
		Name: "ops-test", Accounts: deps.AccountConfigs(),
		APIServer: &config.APIServerConfig{Users: []*config.UserConfig{
			{Username: "operator", AccRoles: map[string]string{"acc": "admin", "blocked": "admin", "read-only": "admin"}},
			{Username: "observer", AccRoles: map[string]string{"acc": "guest"}},
		}},
	}, t.TempDir(), "")
	h := newAPIHandlers(deps)
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	h.RegApiBiz(app.Group("/api/bot", h.AuthMiddleware(secret)))
	admin, err := access.CreateAuthToken("operator", secret, 1)
	if err != nil {
		t.Fatal(err)
	}
	guest, err := access.CreateAuthToken("observer", secret, 1)
	if err != nil {
		t.Fatal(err)
	}

	request := func(method, route, account, token, body, key string, code int, want string) {
		t.Helper()
		req := httptest.NewRequest(method, "/api/bot"+route, strings.NewReader(body))
		req.Header.Set("X-Account", account)
		req.Header.Set("Idempotency-Key", key)
		req.Header.Set(fiber.HeaderContentType, fiber.MIMEApplicationJSON)
		if token != "" {
			req.Header.Set("X-Authorization", "Bearer "+token)
		}
		res, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != code || !strings.Contains(string(data), want) {
			t.Errorf("%s %s = %d %s (%v), want %d with %q", method, route, res.StatusCode, data, err, code, want)
		}
	}
	for _, route := range []string{"/force_enter", "/set_job_params", "/set_job_enabled", "/set_entry_pause"} {
		request(http.MethodPost, route, "acc", "", "{}", "", 401, "")
		request(http.MethodPost, route, "acc", guest, "{}", "", 403, "administrator role")
		request(http.MethodPost, route, "elsewhere", admin, "{}", "", 403, "account unauthorized")
	}
	for _, route := range []string{"/ops", "/remote_audit"} {
		request(http.MethodGet, route, "acc", "", "", "", 401, "")
		request(http.MethodGet, route, "", admin, "", "", 400, "X-Account")
		request(http.MethodGet, route, "elsewhere", admin, "", "", 403, "account unauthorized")
	}
	request(http.MethodGet, "/ops", "acc", guest, "", "", 200, `"can_write":false`)
	request(http.MethodGet, "/ops", "acc", admin, "", "", 200, `"can_write":true`)
	request(http.MethodGet, "/ops", "blocked", admin, "", "", 200, `"can_write":false`)
	request(http.MethodGet, "/ops", "read-only", admin, "", "", 200, `"can_write":false`)
	request(http.MethodPost, "/force_enter", "blocked", admin, `{"side":"long","cost":100,"confirm":true}`, "", 400, "no trade permission")
	request(http.MethodPost, "/force_enter", "read-only", admin, `{"side":"long","cost":100,"confirm":true}`, "", 400, "no order manager")
	request(http.MethodPost, "/set_job_params", "acc", admin, `{"params":{"period":null}}`, "", 400, "must be numeric")
	request(http.MethodPost, "/set_entry_pause", "acc", admin, `{"enabled":false,"disable_hours":1,"idempotency_key":"pause"}`, "pause", 200, `"idempotent":false`)
	request(http.MethodPost, "/set_entry_pause", "acc", admin, `{"enabled":false,"disable_hours":1}`, "pause", 200, `"idempotent":true`)
	request(http.MethodPost, "/set_entry_pause", "acc", admin, `{"enabled":false,"disable_hours":2}`, "pause", 400, "different payload")
	request(http.MethodPost, "/set_entry_pause", "acc", admin, `{"enabled":true}`, "other", 429, "rate limited")
	request(http.MethodGet, "/remote_audit?source=web&actor=operator&action=set_entry_pause", "acc", guest, "", "", 200, `"status":"idempotent"`)
	request(http.MethodGet, "/remote_audit", "acc", guest, "", "", 200, `"dropped":0`)
	request(http.MethodGet, "/remote_audit?action=set_entry_pause", "read-only", admin, "", "", 200, `"records":[]`)
	// delay_entry answers a rate limit like the other remote controls and is audited under the dashboard user
	request(http.MethodPost, "/delay_entry", "acc", admin, `{"secs":1}`, "delay", 200, `"idempotent":false`)
	request(http.MethodPost, "/delay_entry", "acc", admin, `{"secs":2}`, "delay2", 429, "rate limited")
	request(http.MethodGet, "/remote_audit?actor=operator&action=trading_switch", "acc", admin, "", "", 200, `"actor":"operator"`)
}
