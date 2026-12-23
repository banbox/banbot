package live

import (
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/adaptor"
)

// regMCP mounts the account-scoped MCP routes: the MCP transport and the logged-in pairing routes. The public
// pairing-code exchange belongs to the shared routes (regMCPShared).
func (h *apiHandlers) regMCP(app *fiber.App, auth fiber.Handler, cfg config.LiveMCPConfig, market *common.DashboardMarket) {
	if !cfg.Enable {
		h.RegConnectOff(app, auth, cfg)
		return
	}
	registry := h.LiveMCPRegistry(market)
	var transports [mcp.Trade + 1]fiber.Handler
	maxLevel := common.LiveMCPLevel(cfg.Level)
	for level := mcp.Read; level <= maxLevel; level++ {
		transports[level] = adaptor.HTTPHandler(registry.StatelessHTTP(level))
	}
	h.RegConnectBot(app, auth, cfg)
	app.All(mcp.HTTPPath, h.McpTokenAuth(auth), func(c *fiber.Ctx) error {
		if c.Get("Origin") != "" {
			return fiber.NewError(fiber.StatusForbidden, "Origin is not allowed")
		}
		return h.WithStatusAccount(c, func(account string) error {
			user, _ := c.Locals("user").(string)
			userLevel, _ := c.Locals("mcp_level").(string)
			client := strings.TrimSpace(c.Get("MCP-Client-Name", c.Get("User-Agent", "mcp")))
			if client == "" || len(client) > 128 {
				client = "mcp"
			}
			level := min(maxLevel, common.LiveMCPLevel(userLevel))
			c.Locals(op.PrincipalKey{}, op.Principal{Account: strings.Clone(account), Actor: user + "/" + client, User: user, Level: level})
			return transports[level](c)
		})
	})
}

// regMCPShared mounts the routes of the MCP feature that name no account.
func (h *apiHandlers) regMCPShared(app *fiber.App, cfg config.LiveMCPConfig) {
	if cfg.Enable {
		h.RegConnectExchange(app, cfg)
	}
}
