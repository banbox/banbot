package live

import (
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/contrib/websocket"
	"github.com/gofiber/fiber/v2"
)

func (h *apiHandlers) requireLegacyWriteRole(required string) fiber.Handler {
	return func(c *fiber.Ctx) error {
		cfg := h.configView()
		if cfg == nil || cfg.APIServer == nil || !cfg.APIServer.EnforceLegacyWriteRoles {
			return c.Next()
		}
		roles, authenticated := c.Locals("accounts").(map[string]string)
		if !authenticated && c.Locals("user") == nil {
			// RegisterBotAPI delegates authorization to its caller.
			return c.Next()
		}
		return wrapAccount(c, func(account string) error {
			role := roles[account]
			if !strings.EqualFold(role, "admin") && !strings.EqualFold(role, required) {
				return fiber.NewError(fiber.StatusForbidden, required+" or admin account role required")
			}
			return c.Next()
		})
	}
}

func (h *apiHandlers) regChartAPI(app *fiber.App, auth fiber.Handler, cfg *config.APIServerConfig) *base.WsHub {
	kline, ws := app.Group("/api/kline"), app.Group("/api/ws")
	if !cfg.AllowUnauthenticatedChartAPI {
		kline = kline.Group("", auth)
		ws = ws.Group("", chartWebSocketCredentials, auth, requireChartWebSocketExpiry)
	}
	if !h.runtime() {
		base.RegApiKline(kline)
		base.RegApiCsv(kline)
		base.RegApiWebsocket(ws)
		return nil
	}
	dataDeps := h.deps.DataDeps()
	base.RegApiKlineWithRuntimeDeps(kline, *dataDeps)
	base.RegApiCsvAt(kline, h.deps.Config.DataDir)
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
		expires, ok := c.Locals(tokenExpiryKey{}).(time.Time)
		if !ok {
			return fiber.ErrUnauthorized
		}
		base.SetOHLCVExpiry(c, expires)
	}
	return c.Next()
}
