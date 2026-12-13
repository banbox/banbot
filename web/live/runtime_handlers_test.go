package live

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/control"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/live/access"
	"github.com/gofiber/fiber/v2"
)

func TestRuntimeLogAPIUsesOwnedFile(t *testing.T) {
	first, second := testHandlerDeps(t), testHandlerDeps(t)
	for index, deps := range []*biz.RuntimeDeps{first, second} {
		content := fmt.Sprintf("runtime-log-%d", index)
		deps.Core.SetLogFile(filepath.Join(t.TempDir(), "owned.log"))
		if err := os.WriteFile(deps.Core.LogFile(), []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
		app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
		newAPIHandlers(deps).MountDashboardOps(app.Group("", func(c *fiber.Ctx) error {
			c.Locals("accounts", map[string]string{"acc": "admin"})
			return c.Next()
		}))
		request := func(path string) *http.Request {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.Header.Set("X-Account", "acc")
			return req
		}
		response, err := app.Test(request("/log?limit=20480"))
		if err != nil {
			t.Fatal(err)
		}
		var result struct {
			Data string `json:"data"`
		}
		err = json.NewDecoder(response.Body).Decode(&result)
		response.Body.Close()
		if err != nil || response.StatusCode != http.StatusOK || result.Data != content {
			t.Fatalf("runtime log response = %+v, status %d, error %v", result, response.StatusCode, err)
		}
		deps.Core.SetLogFile("")
		response, err = app.Test(request("/log"))
		if err != nil {
			t.Fatal(err)
		}
		var missing struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		err = json.NewDecoder(response.Body).Decode(&missing)
		response.Body.Close()
		if err != nil || response.StatusCode != http.StatusNotFound || missing.Error.Message != "no log file" {
			t.Fatalf("missing log response: %+v, %v", missing, err)
		}
	}
}

func TestRegApiBizRegistersRoutes(t *testing.T) {
	app := fiber.New()
	newAPIHandlers(testHandlerDeps(t)).RegApiBiz(app)

	for _, path := range []string{"/version", "/balance", "/kline/data_sources", "/kline/series"} {
		found := false
		for _, route := range app.Stack()[0] {
			if route.Path == path {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("GET route %s missing", path)
		}
	}
}

func TestAPIHandlersUseOwnedRuntimeState(t *testing.T) {
	first := testHandlerDeps(t)
	second := testHandlerDeps(t)
	firstHandler := newAPIHandlers(first)
	secondHandler := newAPIHandlers(second)

	firstWallet := firstHandler.Wallet("acc")
	secondWallet := secondHandler.Wallet("acc")
	if firstWallet == secondWallet {
		t.Fatal("handlers shared runtime wallet")
	}
	firstWallet.Account = "first-runtime"
	if secondWallet.Account == firstWallet.Account {
		t.Fatal("wallet mutation crossed runtime boundary")
	}

	firstOrders, firstLock := firstHandler.OpenOrders("acc")
	secondOrders, secondLock := secondHandler.OpenOrders("acc")
	if firstOrders == nil || firstLock == nil || secondOrders == nil || secondLock == nil {
		t.Fatal("runtime order state was not resolved")
	}
	firstOrders[1] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1}}
	if _, ok := secondOrders[1]; ok {
		t.Fatal("handlers shared runtime order state")
	}
}

func TestAPIHandlersStrategyVersionsAreSnapshot(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.Strategies = engine.NewState()
	deps.Strategies.SetVersion("owned", 1)
	handler := newAPIHandlers(deps)

	versions := handler.StrategyVersions()
	versions["caller"] = 1
	if _, ok := deps.Strategies.Version("caller"); ok {
		t.Fatal("strategy API returned the mutable version registry")
	}
}

func TestAPIHandlersRemoteSwitchUsesOwnedCore(t *testing.T) {
	deps := testHandlerDeps(t)
	handler := newAPIHandlers(deps)
	other, stateErr := core.NewState(context.Background())
	if stateErr != nil {
		t.Fatal(stateErr)
	}
	const untilMS = int64(123456)
	_, err := handler.Remote.Run(control.RemoteCommand{
		Source: "test", Actor: "test", Account: "acc",
		Action: control.RemoteActionTradingSwitch, UntilMS: untilMS,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := deps.Core.NoEnterUntilFor("acc"); got != untilMS {
		t.Fatalf("runtime no-enter-until = %d, want %d", got, untilMS)
	}
	if got, _ := other.NoEnterUntilFor("acc"); got != 0 {
		t.Fatalf("unrelated core no-enter-until = %d, want unchanged", got)
	}
}

func TestAPIHandlersLoginUsesOwnedAccounts(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.Config = config.NewSpec(&config.Config{
		Name:      "runtime-only",
		APIServer: &config.APIServerConfig{JWTSecretKey: "runtime-secret"},
		Accounts: map[string]*config.AccountConfig{
			"runtime-account": {APIServer: &config.AccPwdRole{Pwd: "runtime-password", Role: "admin"}},
		},
	})
	handler := newAPIHandlers(deps)
	users := handler.ApiUsers()
	if len(users) != 1 || users[0].Username != "runtime-account" {
		t.Fatalf("runtime users = %#v, want only runtime account", users)
	}

	app := fiber.New()
	handler.RegApiPub(app)
	req := httptest.NewRequest(http.MethodPost, "/login", strings.NewReader(`{"username":"runtime-account","password":"runtime-password"}`))
	req.Header.Set(fiber.HeaderContentType, fiber.MIMEApplicationJSON)
	resp, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("login status = %d", resp.StatusCode)
	}
	var body struct {
		Name     string            `json:"name"`
		Accounts map[string]string `json:"accounts"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body.Name != "runtime-only" || body.Accounts["runtime-account"] != "admin" || len(body.Accounts) != 1 {
		t.Fatalf("login response = %#v", body)
	}
}

func TestAPIHandlersAuthRejectsUnknownUserAndUnauthorizedAccount(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.Config = config.NewSpec(&config.Config{
		APIServer: &config.APIServerConfig{JWTSecretKey: "runtime-secret"},
		Accounts: map[string]*config.AccountConfig{
			"allowed": {APIServer: &config.AccPwdRole{Pwd: "password", Role: "admin"}},
		},
	})
	handler := newAPIHandlers(deps)
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	handler.MountDashboardOps(app.Group("", handler.AuthMiddleware("runtime-secret")))

	validToken, err := access.CreateAuthToken("allowed", "runtime-secret", 1)
	if err != nil {
		t.Fatal(err)
	}
	unknownToken, err := access.CreateAuthToken("removed-user", "runtime-secret", 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name, token, account string
		status               int
	}{
		{name: "authorized", token: validToken, account: "allowed", status: http.StatusOK},
		{name: "unknown user", token: unknownToken, account: "allowed", status: http.StatusUnauthorized},
		{name: "unauthorized account", token: validToken, account: "other", status: http.StatusForbidden},
	} {
		t.Run(test.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/balance", nil)
			req.Header.Set("X-Authorization", "Bearer "+test.token)
			req.Header.Set("X-Account", test.account)
			resp, err := app.Test(req, -1)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != test.status {
				t.Fatalf("status = %d, want %d", resp.StatusCode, test.status)
			}
		})
	}
}

func TestStartAPIWithDepsRejectsMissingRuntimeState(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.Config = config.NewSpec(&config.Config{APIServer: &config.APIServerConfig{Enable: true}})
	if server, err := startApiWithDeps(nil, deps); err == nil || server != nil {
		t.Fatalf("startApiWithDeps = %v, %v; want missing dependency error", server, err)
	}
}

func testHandlerDeps(t *testing.T) *biz.RuntimeDeps {
	t.Helper()
	// t.TempDir registers the removal of the test's temp root on its first call only. Cleanups run last-in
	// first-out, so touching it here, before the state's Stop is registered, guarantees the removal happens after
	// the state stopped even when the test asks for its TempDir later (linkTestApp, ...).
	t.TempDir()
	state, err := core.NewState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// The state owns the background writers of the handlers (the remote command audit writer flushes into
	// <data dir>/logs every 100 ms until the state exits). A test that drops it leaves the writer running into
	// the removal of t.TempDir (`directory not empty`, or a recreated directory), the flake of the kill-switch and
	// approval tests under load. Cleanups run last-in first-out: the state stops, and drains its audit queue,
	// before the temp root (registered above) is removed.
	t.Cleanup(state.Stop)
	accounts := map[string]*config.AccountConfig{"acc": {}}
	deps := &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: state, Clock: btime.NewClockState(true, nil), Config: config.NewSpec(&config.Config{Accounts: accounts}), Kill: core.NewKillSwitch()},

		Orders:  ormo.NewOrderState(),
		Trading: biz.NewTradingState(),

		Accounts: rtenv.NewAccountBook(accounts),
	}
	deps.Data = data.NewRuntimeDeps(deps.Env, nil, nil, nil, nil, nil)
	return deps
}
