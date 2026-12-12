package live

import (
	"context"
	"strings"
	"sync"

	"github.com/banbox/banbot/web/agent"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

func (h *apiHandlers) regAgentAPI(api fiber.Router) {
	parent := context.Background()
	if h.deps.Core != nil && h.deps.Core.Context() != nil {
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
				return h.withStatusAccount(c, func(string) error { return next(c) })
			}
		},
	})
	op.Fiber(api, op.FiberOptions{Principal: h.accountPrincipal}, h.agentOrderOp())
}

type agentOrderIn struct {
	ID int `json:"id" query:"id" validate:"required,gt=0,lt=9223372036854775807"`
}

type agentOrderOut struct {
	Data any `json:"data"`
}

// agentOrderOp reads one bot order for the agent page.
func (h *apiHandlers) agentOrderOp() op.Op {
	return op.Operation[*apiHandlers, agentOrderIn, agentOrderOut]{
		Meta: op.Meta{Name: "get_agent_order", Summary: "Read one bot order for the agent page", Path: "/agent/order", Level: op.Read, Idempotent: true},
		Handle: func(ctx context.Context, h *apiHandlers, in agentOrderIn) (agentOrderOut, error) {
			p, err := op.RequireAccount(ctx)
			if err != nil {
				return agentOrderOut{}, err
			}
			order, err := h.readOrderDetail(ctx, p.Account, in.ID)
			return agentOrderOut{Data: order}, err
		},
	}.Bind(h)
}
