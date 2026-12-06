package live

import (
	"context"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/adaptor"
)

type liveMCPIdentityKey struct{}

type liveMCPIdentity struct {
	account string
	actor   string
	user    string
}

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
			identity := liveMCPIdentity{account: strings.Clone(account), actor: user + "/" + client, user: user}
			c.Locals(liveMCPIdentityKey{}, identity)
			return transports[min(maxLevel, liveMCPLevel(userLevel))](c)
		})
	})
}

func mcpIdentity(ctx context.Context) (liveMCPIdentity, error) {
	identity, ok := ctx.Value(liveMCPIdentityKey{}).(liveMCPIdentity)
	if !ok || identity.account == "" || identity.actor == "" {
		return liveMCPIdentity{}, liveToolError("authorization", "account", "an authenticated account is required")
	}
	return identity, nil
}
