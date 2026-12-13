package gwlink

import (
	"context"
	"strings"
	"sync"

	"github.com/banbox/banbot/web/agent"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

func (h *Link) regAgentAPI(api fiber.Router) {
	parent := context.Background()
	if h.Deps.Core != nil && h.Deps.Core.Context() != nil {
		parent = h.Deps.Core.Context()
	}
	cfg := h.ConfigView()
	chat := agent.NewServer(parent, cfg)
	var once sync.Once
	var registry *mcp.Registry
	withAccess := func(handler func(*fiber.Ctx, agent.Access) error) fiber.Handler {
		return func(c *fiber.Ctx) error {
			return h.WithStatusAccount(c, func(account string) error {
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
					market, _ := c.Locals("dashboardMarket").(*common.DashboardMarket)
					registry = h.LiveMCPRegistry(market)
				})
				access.Registry = registry
				access.Level = min(common.LiveMCPLevel(cfg.APIServer.MCP.Level), common.LiveMCPLevel(userLevel))
				access.Context = context.WithValue(parent, op.PrincipalKey{}, op.Principal{Account: access.Account, Actor: user + "/browser-agent", User: user, Level: mcp.Trade})
				return handler(c, access)
			})
		}
	}
	chat.Mount(api, agent.Routes{
		With: withAccess,
		Endpoint: func(access agent.Access) agent.MCPSettings {
			if access.Registry != nil {
				return agent.MCPSettings{Enabled: true, URL: mcp.HTTPPath, Auth: "account_jwt"}
			}
			return agent.MCPSettings{Auth: "none"}
		},
		WrapModel: func(next fiber.Handler) fiber.Handler {
			return func(c *fiber.Ctx) error {
				return h.WithStatusAccount(c, func(string) error { return next(c) })
			}
		},
	})
	op.Fiber(api, op.FiberOptions{Principal: h.AccountPrincipal}, h.AgentOrderOp())
}
