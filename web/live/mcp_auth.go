package live

import (
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/live/calllog"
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
	h.recordMCPCalls(registry, cfg.CallLog)
	var transports [mcp.Trade + 1]fiber.Handler
	maxLevel := common.LiveMCPLevel(cfg.Level)
	for level := mcp.Read; level <= maxLevel; level++ {
		// the adaptor builds its net/http request on the fasthttp buffers
		transports[level] = adaptor.HTTPHandler(op.CloneRequest(registry.StatelessHTTP(level)))
	}
	h.RegConnectBot(app, auth, cfg)
	app.All(mcp.HTTPPath, h.McpTokenAuth(auth), func(c *fiber.Ctx) error {
		if c.Get("Origin") != "" {
			return fiber.NewError(fiber.StatusForbidden, "Origin is not allowed")
		}
		// WrapAccount also refuses an account outside the roles of the login or the scope of the key
		return common.WrapAccount(c, func(account string) error {
			if err := h.CheckStatusAccount(account); err != nil {
				return err
			}
			user, _ := c.Locals("user").(string)
			userLevel, _ := c.Locals("mcp_level").(string)
			client := strings.TrimSpace(c.Get("MCP-Client-Name", c.Get("User-Agent", "mcp")))
			if client == "" || len(client) > 128 {
				client = "mcp"
			}
			level := min(maxLevel, common.LiveMCPLevel(userLevel))
			keyID, _ := c.Locals("mcp_token_id").(string)
			label, _ := c.Locals("mcp_token_label").(string)
			keyID = strings.Clone(keyID)
			principal := user
			if keyID == "" {
				label = client
			} else {
				// A paired key is a requester of its own, not the person who created it.
				principal = config.PairedPrincipal(keyID)
				// Every write tool sits behind this: a key whose creator lost the account or the level only reads.
				level = min(level, max(mcp.Read, h.PairedKeyLevel(keyID, account)))
			}
			c.Locals(calllog.ContextKey, calllog.Client{KeyID: keyID, Label: strings.Clone(label)})
			c.Locals(op.PrincipalKey{}, op.Principal{Account: strings.Clone(account), Actor: principal + "/" + client, User: principal, KeyID: keyID, Level: level, External: true})
			return transports[level](c)
		})
	})
}

// recordMCPCalls records the calls of the mounted endpoint only: the registries of the dashboard assistant
// and the fleet gateway are built separately and stay unobserved.
func (h *apiHandlers) recordMCPCalls(registry *mcp.Registry, cfg config.LiveMCPCallLogConfig) {
	dir := ""
	if h.Deps.Config != nil {
		dir = h.Deps.Config.DataDir()
	}
	h.MCPCalls = calllog.New(calllog.Options{Dir: dir, Disabled: cfg.Disable || dir == "",
		RetentionDays: cfg.RetentionDays, MaxRows: cfg.MaxRows})
	registry.SetCallObserver(h.MCPCalls.Observer())
	if h.Deps.Core != nil {
		h.Deps.Core.OnExit(h.MCPCalls.Close)
	}
}

// regMCPShared mounts the routes of the MCP feature that name no account.
func (h *apiHandlers) regMCPShared(app *fiber.App, cfg config.LiveMCPConfig) {
	if cfg.Enable {
		h.RegConnectExchange(app, cfg)
	}
}
