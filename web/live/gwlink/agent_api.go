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
	var once, backgroundOnce sync.Once
	var registry, background *mcp.Registry
	// accessFor resolves the registry, level and principal of one login, or nothing when live MCP is off.
	accessFor := func(access agent.Access, userLevel string, tools *mcp.Registry) agent.Access {
		access.Registry = tools
		access.Level = min(common.LiveMCPLevel(cfg.APIServer.MCP.Level), common.LiveMCPLevel(userLevel))
		access.Context = context.WithValue(parent, op.PrincipalKey{}, op.Principal{Account: access.Account, Actor: access.User + "/browser-agent", User: access.User, Level: mcp.Trade})
		return access
	}
	// A daily check runs without a request, so the login is checked against the current configuration.
	chat.EnableSessions(dataDir(h), agent.Background{Access: func(account, user string) (agent.Access, bool) {
		if cfg == nil || cfg.APIServer == nil || !cfg.APIServer.MCP.Enable || h.CheckStatusAccount(account) != nil {
			return agent.Access{}, false
		}
		for _, u := range h.ApiUsers() {
			if u != nil && u.Username == user && u.AccRoles[account] != "" {
				// Built apart from the request registry, which takes the dashboard market of a request.
				backgroundOnce.Do(func() { background = h.LiveMCPRegistry(nil) })
				return accessFor(agent.Access{Live: true, Account: account, User: user}, u.MCPLevel, background), true
			}
		}
		return agent.Access{}, false
	}})
	withAccess := func(handler func(*fiber.Ctx, agent.Access) error) fiber.Handler {
		return func(c *fiber.Ctx) error {
			return h.WithStatusAccount(c, func(account string) error {
				user, _ := c.Locals("user").(string)
				access := agent.Access{Live: true, Account: strings.Clone(account), User: strings.Clone(user)}
				if cfg == nil || cfg.APIServer == nil || !cfg.APIServer.MCP.Enable {
					return handler(c, access)
				}
				userLevel, _ := c.Locals("mcp_level").(string)
				if user == "" {
					return fiber.ErrUnauthorized
				}
				market, _ := c.Locals("dashboardMarket").(*common.DashboardMarket)
				once.Do(func() { registry = h.LiveMCPRegistry(market) })
				return handler(c, accessFor(access, userLevel, registry))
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

// dataDir is where the assistant keeps its conversations; empty when the runtime has none.
func dataDir(h *Link) string {
	if h.Deps.Config == nil {
		return ""
	}
	return h.Deps.Config.DataDir()
}
