package access

import (
	"context"
	"strconv"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/connect"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg/utils"
	"github.com/gofiber/fiber/v2"
)

// connectService opens (once) the token service of this robot's data directory.
func (h *Access) connectService() *connect.Service {
	h.LazyMu.Lock()
	defer h.LazyMu.Unlock()
	if h.ConnectSvc == nil {
		h.ConnectSvc = connect.New(func() string {
			if h.Deps.Config == nil {
				return ""
			}
			return h.Deps.Config.DataDir()
		})
	}
	return h.ConnectSvc
}

// ConnectService is the pairing-token service of this handler set, opened on first use. A server with several
// account runtimes hands the front's service to every account set so tokens are issued and redeemed in one place.
func (h *Access) ConnectService() *connect.Service { return h.connectService() }

func (h *Access) connectStore() (*pairing.Store, error) { return h.connectService().Store() }

func (h *Access) apiUser(name string) *config.UserConfig {
	for _, u := range h.ApiUsers() {
		if u != nil && u.Username == name {
			return u
		}
	}
	return nil
}

func levelToPairing(l mcp.Level) pairing.Level {
	switch l {
	case mcp.Trade:
		return pairing.LevelTrade
	case mcp.Operate:
		return pairing.LevelOperate
	}
	return pairing.LevelRead
}

func levelFromPairing(l pairing.Level) mcp.Level {
	switch l {
	case pairing.LevelTrade:
		return mcp.Trade
	case pairing.LevelOperate:
		return mcp.Operate
	}
	return mcp.Read
}

// apiKeyFromRequest returns a Banbot API key presented as a bearer token in
// Authorization or X-Authorization (JWTs never start with the bbk_ prefix).
func apiKeyFromRequest(c *fiber.Ctx) (string, bool) {
	for _, name := range []string{"Authorization", "X-Authorization"} {
		if scheme, secret, ok := strings.Cut(c.Get(name), " "); ok && strings.EqualFold(scheme, "Bearer") &&
			strings.HasPrefix(secret, pairing.APIKeyPrefix) {
			return secret, true
		}
	}
	return "", false
}

// mcpTokenAuth accepts API keys as a second credential for the MCP route; any
// other request falls through to the JWT middleware. A key reads with the access
// of the person who created it, never above that person's role, mcp_level or
// allowed IPs; its writes and requests carry the key's own principal (agent:<id>),
// and it carries neither the JWT expiry nor the "JWT verified" mark, so it can
// never approve operations, create tokens or use other dashboard APIs.
func (h *Access) McpTokenAuth(jwtAuth fiber.Handler) fiber.Handler {
	return func(c *fiber.Ctx) error {
		secret, ok := apiKeyFromRequest(c)
		if !ok {
			return jwtAuth(c)
		}
		store, err := h.connectStore()
		if err != nil {
			return fiber.NewError(fiber.StatusUnauthorized, "invalid token")
		}
		tok, err := store.Verify(secret)
		if err != nil || tok.Audience != pairing.AudienceLive {
			return fiber.NewError(fiber.StatusUnauthorized, "invalid token")
		}
		user := h.apiUser(tok.Owner)
		if user == nil {
			return fiber.NewError(fiber.StatusUnauthorized, "invalid token")
		}
		if ip := h.ClientIP(c); len(user.AllowIPs) > 0 && !utils.ArrContains(user.AllowIPs, ip) {
			return fiber.NewError(fiber.StatusUnauthorized, "unauthorized from ip: "+ip)
		}
		roles := make(map[string]string)
		for account, role := range user.AccRoles {
			if tok.InScope(account) {
				roles[account] = role
			}
		}
		level := min(common.LiveMCPLevel(user.MCPLevel), levelFromPairing(tok.Level))
		c.Locals("user", user.Username)
		c.Locals("accounts", roles)
		c.Locals("mcp_level", levelName(level))
		c.Locals("mcp_token_id", tok.ID)
		c.Locals("mcp_token_label", tok.Label)
		return c.Next()
	}
}

func levelName(l mcp.Level) string {
	switch l {
	case mcp.Trade:
		return "trade"
	case mcp.Operate:
		return "operate"
	}
	return "read"
}

func (h *Access) RegConnectAPI(app *fiber.App, auth fiber.Handler, cfg config.LiveMCPConfig) {
	h.RegConnectExchange(app, cfg)
	h.RegConnectBot(app, auth, cfg)
}

// RegConnectExchange mounts the public pairing-code exchange. The pairing code is the credential of the exchange,
// so no login is required.
func (h *Access) RegConnectExchange(app *fiber.App, cfg config.LiveMCPConfig) {
	op.Fiber(app.Group("/api"), op.FiberOptions{Principal: h.RequestPrincipal}, h.ConnectOps(cfg)[0])
}

// RegConnectBot mounts the logged-in pairing routes of the dashboard.
func (h *Access) RegConnectBot(app *fiber.App, auth fiber.Handler, cfg config.LiveMCPConfig) {
	op.Fiber(app.Group("/api/bot", auth), op.FiberOptions{Principal: h.RequestPrincipal}, h.ConnectOps(cfg)[1:]...)
}

// RegConnectOff mounts only the key list of a robot whose MCP is off, so the dashboard learns that from an answer
// instead of a 404 it logs as a failed request.
func (h *Access) RegConnectOff(app *fiber.App, auth fiber.Handler, cfg config.LiveMCPConfig) {
	op.Fiber(app.Group("/api/bot", auth), op.FiberOptions{Principal: h.RequestPrincipal}, h.ConnectOps(cfg)[2])
}

type connectTokensOut struct {
	Tokens  []pairing.View `json:"tokens"`
	Clients []string       `json:"clients"`
	// Enabled is false on a robot whose MCP is off: it lists no key and mounts no other pairing route.
	Enabled bool `json:"enabled"`
}

type connectRevokeIn struct {
	ID string `json:"id" validate:"required"`
}

type okOut struct {
	OK bool `json:"ok"`
}

// connectOps are the pairing routes of the dashboard; the first, the code exchange, is public.
func (h *Access) ConnectOps(cfg config.LiveMCPConfig) []op.Op {
	return []op.Op{
		op.Operation[*Access, pairing.ExchangeRequest, pairing.ExchangeResponse]{
			Meta: op.Meta{Name: "exchange_connect_code", Summary: "Exchange a pairing code for an MCP API key", Method: "POST",
				Path: "/connect/exchange", Level: op.Read, NoStore: true},
			Handle: func(ctx context.Context, h *Access, req pairing.ExchangeRequest) (pairing.ExchangeResponse, error) {
				p, _ := op.PrincipalFrom(ctx)
				return h.connectService().Redeem(req, p.IP)
			},
		}.Bind(h),
		op.Operation[*Access, pairing.CodeRequest, pairing.CodeResponse]{
			Meta: op.Meta{Name: "create_connect_code", Summary: "Create a single-use pairing code for an MCP client", Method: "POST",
				Path: "/connect/code", Level: op.Read, NoStore: true},
			Handle: func(ctx context.Context, h *Access, req pairing.CodeRequest) (pairing.CodeResponse, error) {
				return h.createConnectCode(ctx, cfg, req)
			},
		}.Bind(h),
		op.Operation[*Access, struct{}, connectTokensOut]{
			Meta: op.Meta{Name: "list_connect_tokens", Summary: "List the API keys created by the logged-in user", Path: "/connect/tokens",
				Level: op.Read, NoStore: true, Idempotent: true},
			Handle: func(ctx context.Context, h *Access, _ struct{}) (connectTokensOut, error) {
				if !cfg.Enable {
					return connectTokensOut{Tokens: []pairing.View{}, Clients: []string{}}, nil
				}
				p, _ := op.PrincipalFrom(ctx)
				tokens, err := h.connectService().Tokens(pairing.AudienceLive, p.User)
				return connectTokensOut{Tokens: tokens, Clients: pairing.Clients, Enabled: true}, err
			},
		}.Bind(h),
		op.Operation[*Access, connectRevokeIn, okOut]{
			Meta: op.Meta{Name: "revoke_connect_token", Summary: "Revoke an API key created by the logged-in user", Method: "POST",
				Path: "/connect/revoke", Level: op.Read},
			Handle: func(ctx context.Context, h *Access, in connectRevokeIn) (okOut, error) {
				p, _ := op.PrincipalFrom(ctx)
				if !p.Verified {
					return okOut{}, &mcp.ToolError{Code: mcp.CodeUnauthorized, Stage: "authorization", Reason: "a fresh login is required"}
				}
				return okOut{OK: true}, h.connectService().Revoke(pairing.Creator{Name: p.User, Human: true}, pairing.AudienceLive, p.User, in.ID)
			},
		}.Bind(h),
	}
}

func (h *Access) createConnectCode(ctx context.Context, cfg config.LiveMCPConfig, req pairing.CodeRequest) (pairing.CodeResponse, error) {
	p, _ := op.PrincipalFrom(ctx)
	if !p.Verified {
		return pairing.CodeResponse{}, &mcp.ToolError{Code: mcp.CodeUnauthorized, Stage: "authorization", Reason: "a fresh login is required"}
	}
	if p.Account == "" || p.User == "" {
		return pairing.CodeResponse{}, connect.Invalid("X-Account", "header `X-Account` missing")
	}
	forbidden := func(reason string) error {
		return &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Reason: reason}
	}
	if !strings.EqualFold(p.Roles[p.Account], "admin") {
		return pairing.CodeResponse{}, forbidden("admin account role required")
	}
	// A person must re-enter the password; a stolen session cannot mint keys.
	u := h.apiUser(p.User)
	guard, guardCfg := h.stratLimiter(), h.guardConfig()
	key := "connect:" + p.User
	if wait, _ := guard.Allow(guardCfg, p.IP, key); wait > 0 {
		return pairing.CodeResponse{}, &mcp.ToolError{Code: mcp.CodeRateLimited, Stage: "rate_limit", Reason: "too many attempts",
			Retryable: true, RetryAfterMS: int64(wait) * 1000}
	}
	if u == nil || !VerifyAPIPassword(u, req.Password) {
		guard.Fail(guardCfg, p.IP, key)
		return pairing.CodeResponse{}, &mcp.ToolError{Code: mcp.CodeUnauthorized, Stage: "authorization", Reason: "password required"}
	}
	guard.Success(p.IP, key)
	if !cfg.Enable {
		return pairing.CodeResponse{}, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "conflict", Reason: "MCP is not enabled on this robot (api_server.mcp.enable)"}
	}
	base := p.Origin
	if req.BaseURL != "" {
		var err error
		if base, err = pairing.ValidBaseURL(req.BaseURL); err != nil {
			return pairing.CodeResponse{}, connect.Invalid("base_url", err.Error())
		}
	}
	// The pairing store keeps these: never keep strings of the request buffer.
	account := strings.Clone(p.Account)
	op.CloneStrings(&req)
	scope := req.Scope
	if len(scope) == 0 {
		scope = []string{account}
	}
	for _, a := range scope {
		if !strings.EqualFold(p.Roles[a], "admin") {
			return pairing.CodeResponse{}, forbidden("scope contains an account you do not administer")
		}
	}
	if level, _, _, err := req.Resolve(); err == nil {
		if reason := levelRefusal(level, cfg.Level, u); reason != "" {
			return pairing.CodeResponse{}, forbidden(reason)
		}
	}
	mcpURL := base + mcp.HTTPPath
	return h.connectService().Code(connect.Issue{
		Audience: pairing.AudienceLive, Request: req, Scope: scope, Account: account,
		Creator:    pairing.Creator{Name: p.User, Human: true, MaxLevel: levelToPairing(min(common.LiveMCPLevel(cfg.Level), common.LiveMCPLevel(u.MCPLevel)))},
		ServerName: pairing.EntryName(pairing.AudienceLive, account), URL: mcpURL,
		DefaultLabel: account, ExchangeBase: base,
	})
}

// levelRefusal names the configuration keys that keep a key of level from being created: the robot's
// api_server.mcp.level and the creator's own mcp_level, whichever are lower. An unset key means read.
func levelRefusal(level pairing.Level, robotLevel string, u *config.UserConfig) string {
	var limits []string
	for _, limit := range []struct{ key, value string }{
		{"api_server.mcp.level", robotLevel},
		{"mcp_level of user " + strconv.Quote(u.Username) + " in api_server.users", u.MCPLevel},
	} {
		if allowed := common.LiveMCPLevel(limit.value); level > levelToPairing(allowed) {
			limits = append(limits, limit.key+" is `"+levelName(allowed)+"`")
		}
	}
	if len(limits) == 0 {
		return ""
	}
	return "this robot cannot issue a `" + level.String() + "` key: " + strings.Join(limits, " and ") +
		"; raise it in the configuration and restart the bot"
}
