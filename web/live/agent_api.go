package live

import (
	"context"
	"math"
	"strconv"
	"strings"
	"sync"

	"github.com/banbox/banbot/web/agent"
	"github.com/banbox/banbot/web/mcp"
	"github.com/gofiber/fiber/v2"
)

func (h *apiHandlers) regAgentAPI(api fiber.Router) {
	parent := context.Background()
	if h.runtime() && h.deps.Core != nil && h.deps.Core.Context() != nil {
		parent = h.deps.Core.Context()
	}
	cfg := h.configView()
	chat := agent.NewServer(parent, cfg)
	var once sync.Once
	var registry *mcp.Registry
	withAccess := func(handler func(*fiber.Ctx, agent.Access) error) fiber.Handler {
		return func(c *fiber.Ctx) error {
			return h.withStatusAccount(c, func(account string) error {
				access := agent.Access{Live: true, Account: strings.Clone(account)}
				if cfg == nil || cfg.APIServer == nil || !cfg.APIServer.MCP.Enable {
					return handler(c, access)
				}
				user, _ := c.Locals("user").(string)
				userLevel, _ := c.Locals("mcp_level").(string)
				if user == "" {
					return fiber.ErrUnauthorized
				}
				once.Do(func() {
					market, _ := c.Locals("dashboardMarket").(*dashboardMarket)
					registry = h.liveMCPRegistry(market)
				})
				access.Registry = registry
				access.Level = min(liveMCPLevel(cfg.APIServer.MCP.Level), liveMCPLevel(userLevel))
				access.Actor = user + "/browser-agent"
				access.Context = context.WithValue(parent, liveMCPIdentityKey{}, liveMCPIdentity{account: access.Account, actor: access.Actor, user: user})
				return handler(c, access)
			})
		}
	}
	api.Get("/agent/status", withAccess(chat.Status))
	api.Post("/agent/chat", withAccess(chat.Chat))
	api.Post("/agent/confirm", withAccess(chat.Confirm))
	api.Get("/agent/order", h.getAgentOrder)
	api.Get("/agent/settings", withAccess(func(c *fiber.Ctx, access agent.Access) error {
		endpoint := agent.MCPSettings{Auth: "none"}
		if access.Registry != nil {
			endpoint = agent.MCPSettings{Enabled: true, URL: mcp.HTTPPath, Auth: "account_jwt"}
		}
		return chat.Settings(c, access, endpoint)
	}))
	api.Post("/agent/model_test", func(c *fiber.Ctx) error {
		return h.withStatusAccount(c, func(_ string) error { return chat.ModelTest(c) })
	})
}

func (h *apiHandlers) getAgentOrder(c *fiber.Ctx) error {
	return h.withStatusAccount(c, func(account string) error {
		id, err := strconv.Atoi(c.Query("id"))
		if err != nil || id <= 0 || id == math.MaxInt {
			return fiber.NewError(fiber.StatusBadRequest, "invalid order ID")
		}
		orders, err := h.readBotOrders(account, botOrderArgs{AfterID: -(id + 1), Limit: 1}, true)
		if err != nil {
			return err
		}
		if len(orders) != 1 || orders[0].ID != int64(id) {
			return fiber.ErrNotFound
		}
		return c.JSON(fiber.Map{"data": orders[0]})
	})
}
