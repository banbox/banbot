package live

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/banbox/banbot/web/base"

	"github.com/banbox/banbot/web/live/common"
	"github.com/gofiber/fiber/v2"
)

func TestWrapAccountDeniesWithoutGrants(t *testing.T) {
	for _, tc := range []struct {
		name   string
		locals map[string]string
		set    bool
		header string
		want   int
	}{
		{"no auth locals", nil, false, "acc", http.StatusForbidden},
		{"account not granted", map[string]string{"other": "admin"}, true, "acc", http.StatusForbidden},
		{"nil grants", nil, true, "acc", http.StatusForbidden},
		{"granted", map[string]string{"acc": "admin"}, true, "acc", http.StatusNoContent},
		{"missing header", map[string]string{"acc": "admin"}, true, "", http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := fiber.New()
			app.Get("/", func(c *fiber.Ctx) error {
				if tc.set {
					c.Locals("accounts", tc.locals)
				}
				return common.WrapAccount(c, func(string) error { return c.SendStatus(http.StatusNoContent) })
			})
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			if tc.header != "" {
				req.Header.Set("X-Account", tc.header)
			}
			rsp, err := app.Test(req, -1)
			if err != nil {
				t.Fatal(err)
			}
			rsp.Body.Close()
			if rsp.StatusCode != tc.want {
				t.Fatalf("status = %d, want %d", rsp.StatusCode, tc.want)
			}
		})
	}
}

func TestLiveListEndpointsRejectExcessiveLimit(t *testing.T) {
	h := newAPIHandlers(testHandlerDeps(t))
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	app.Use(func(c *fiber.Ctx) error {
		c.Locals("accounts", map[string]string{"acc": "admin"})
		return c.Next()
	})
	h.MountDashboardOps(app)
	for _, path := range []string{"/orders?limit=201", "/incomes?type=REALIZED_PNL&limit=1001", "/log?limit=1048577"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-Account", "acc")
		rsp, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		rsp.Body.Close()
		if rsp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s = %d, want 400", path, rsp.StatusCode)
		}
	}
}
