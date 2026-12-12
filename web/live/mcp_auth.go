package live

import (
	"context"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/adaptor"
)

func liveMCPLevel(value string) mcp.Level {
	switch value {
	case "operate":
		return mcp.Operate
	case "trade":
		return mcp.Trade
	default:
		return mcp.Read
	}
}

func (h *apiHandlers) regMCP(app *fiber.App, auth fiber.Handler, cfg config.LiveMCPConfig, market *dashboardMarket) {
	if !cfg.Enable {
		return
	}
	registry := h.liveMCPRegistry(market)
	var transports [mcp.Trade + 1]fiber.Handler
	maxLevel := liveMCPLevel(cfg.Level)
	for level := mcp.Read; level <= maxLevel; level++ {
		transports[level] = adaptor.HTTPHandler(registry.StatelessHTTP(level))
	}
	h.regConnectAPI(app, auth, cfg)
	app.All(mcp.HTTPPath, h.mcpTokenAuth(auth), func(c *fiber.Ctx) error {
		if c.Get("Origin") != "" {
			return fiber.NewError(fiber.StatusForbidden, "Origin is not allowed")
		}
		return h.withStatusAccount(c, func(account string) error {
			user, _ := c.Locals("user").(string)
			userLevel, _ := c.Locals("mcp_level").(string)
			client := strings.TrimSpace(c.Get("MCP-Client-Name", c.Get("User-Agent", "mcp")))
			if client == "" || len(client) > 128 {
				client = "mcp"
			}
			level := min(maxLevel, liveMCPLevel(userLevel))
			c.Locals(op.PrincipalKey{}, op.Principal{Account: strings.Clone(account), Actor: user + "/" + client, User: user, Level: level})
			return transports[level](c)
		})
	})
}

func mcpIdentity(ctx context.Context) (op.Principal, error) {
	identity, ok := op.PrincipalFrom(ctx)
	if !ok || identity.Account == "" || identity.Actor == "" {
		return op.Principal{}, liveToolError("authorization", "account", "an authenticated account is required")
	}
	return identity, nil
}
