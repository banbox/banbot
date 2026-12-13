package live

import (
	"net/http/httptest"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/live/access"
	"github.com/gofiber/fiber/v2"
)

func TestOrderLifecycleRouteRequiresAuthorizedAccount(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	deps.Config = config.NewSpec(&config.Config{APIServer: &config.APIServerConfig{
		Users: []*config.UserConfig{
			{Username: "viewer", AccRoles: map[string]string{"acc": "view", "other": "view"}},
			{Username: "other-viewer", AccRoles: map[string]string{"other": "view"}},
		},
	}})
	const secret = "order-lifecycle-test"
	token, err := access.CreateAuthToken("viewer", secret, 1)
	if err != nil {
		t.Fatal(err)
	}
	otherToken, err := access.CreateAuthToken("other-viewer", secret, 1)
	if err != nil {
		t.Fatal(err)
	}
	h := newAPIHandlers(deps)
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	h.MountDashboardOps(app.Group("/api/bot", h.AuthMiddleware(secret)))

	for _, tc := range []struct {
		account, token, id string
		status             int
	}{
		{"acc", "", "21", 401},
		{"acc", otherToken, "21", 403},
		{"other", token, "21", 403},
		{"acc", token, "0", 400},
		{"acc", token, "21", 404},
	} {
		req := httptest.NewRequest("GET", "/api/bot/order_lifecycle?order_id="+tc.id, nil)
		req.Header.Set("X-Account", tc.account)
		if tc.token != "" {
			req.Header.Set("X-Authorization", "Bearer "+tc.token)
		}
		res, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != tc.status {
			t.Errorf("account %q, order %q: got %d, want %d", tc.account, tc.id, res.StatusCode, tc.status)
		}
	}
}
