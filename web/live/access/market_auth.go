package access

import (
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/contrib/websocket"
	"github.com/gofiber/fiber/v2"
)

// requireAnyWriteRole guards the chart routes that write into the robot's data directory without naming an
// account (the CSV upload): the login must hold grants and at least one
// write role (operate, trade or admin) on some account. A request that never passed the authentication
// middleware carries no grants and is refused.
func (h *Access) requireAnyWriteRole(c *fiber.Ctx) error {
	roles, authenticated := c.Locals("accounts").(map[string]string)
	if !authenticated {
		return fiber.ErrUnauthorized
	}
	for _, role := range roles {
		switch strings.ToLower(role) {
		case "admin", "trade", "operate":
			return c.Next()
		}
	}
	return fiber.NewError(fiber.StatusForbidden, "operate, trade or admin account role required")
}

func (h *Access) RegChartAPI(app *fiber.App, auth fiber.Handler, cfg *config.APIServerConfig) *base.WsHub {
	kline, ws := app.Group("/api/kline"), app.Group("/api/ws")
	if cfg.AllowUnauthenticatedChartAPI {
		// Anyone may read, but a login that is sent must still be a valid one.
		verify := func(c *fiber.Ctx) error {
			if c.Get("X-Authorization") == "" {
				return c.Next()
			}
			return auth(c)
		}
		kline = kline.Group("", verify)
		ws = ws.Group("", chartWebSocketCredentials, verify)
	} else {
		kline = kline.Group("", auth)
		ws = ws.Group("", chartWebSocketCredentials, auth, requireChartWebSocketExpiry)
	}
	dataDeps := h.Deps.DataDeps()
	base.RegApiKline(kline, *dataDeps, op.FiberOptions{})
	// the upload needs a login even when the chart reads are open
	uploadGuards := []fiber.Handler{h.requireAnyWriteRole}
	if cfg.AllowUnauthenticatedChartAPI {
		uploadGuards = []fiber.Handler{auth, h.requireAnyWriteRole}
	}
	base.RegApiCsvAt(kline, h.Deps.Config.DataDir(), op.FiberOptions{}, uploadGuards...)
	hub := base.NewWsHub(dataDeps)
	base.RegApiWebsocketWithHub(ws, hub)
	return hub
}

func chartWebSocketCredentials(c *fiber.Ctx) error {
	if websocket.IsWebSocketUpgrade(c) && c.Get("X-Authorization") == "" {
		for _, offered := range strings.Split(c.Get("Sec-WebSocket-Protocol"), ",") {
			if token, ok := strings.CutPrefix(strings.TrimSpace(offered), "bearer."); ok {
				c.Request().Header.Set("X-Authorization", "Bearer "+token)
				break
			}
		}
	}
	return c.Next()
}

func requireChartWebSocketExpiry(c *fiber.Ctx) error {
	if websocket.IsWebSocketUpgrade(c) {
		expires, ok := c.Locals(common.TokenExpiryKey{}).(time.Time)
		if !ok {
			return fiber.ErrUnauthorized
		}
		base.SetOHLCVExpiry(c, expires)
	}
	return c.Next()
}
