package live

import (
	"context"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/connect"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg/utils"
	"github.com/gofiber/fiber/v2"
)

// connectService opens (once) the token service of this robot's data directory.
func (h *apiHandlers) connectService() *connect.Service {
	h.lazyMu.Lock()
	defer h.lazyMu.Unlock()
	if h.connectSvc == nil {
		h.connectSvc = connect.New(func() string {
			if h.deps.Config == nil {
				return ""
			}
			return h.deps.Config.DataDir()
		})
	}
	return h.connectSvc
}

func (h *apiHandlers) connectStore() (*pairing.Store, error) { return h.connectService().Store() }

func (h *apiHandlers) apiUser(name string) *config.UserConfig {
	for _, u := range h.apiUsers() {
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
// other request falls through to the JWT middleware. A key acts as the person
// who created it, never above that person's role, mcp_level or allowed IPs,
// and it carries neither the JWT expiry nor the "JWT verified" mark, so it can
// never approve operations, create tokens or use other dashboard APIs.
func (h *apiHandlers) mcpTokenAuth(jwtAuth fiber.Handler) fiber.Handler {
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
		if ip := h.clientIP(c); len(user.AllowIPs) > 0 && !utils.ArrContains(user.AllowIPs, ip) {
			return fiber.NewError(fiber.StatusUnauthorized, "unauthorized from ip: "+ip)
		}
		roles := make(map[string]string)
		for account, role := range user.AccRoles {
			if tok.InScope(account) {
				roles[account] = role
			}
		}
		level := min(liveMCPLevel(user.MCPLevel), levelFromPairing(tok.Level))
		c.Locals("user", user.Username)
		c.Locals("accounts", roles)
		c.Locals("mcp_level", levelName(level))
		c.Locals("mcp_token_id", tok.ID)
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

func (h *apiHandlers) regConnectAPI(app *fiber.App, auth fiber.Handler, cfg config.LiveMCPConfig) {
	ops := h.connectOps(cfg)
	// The pairing code is the credential of the exchange, so no login is required.
	op.Fiber(app.Group("/api"), op.FiberOptions{Principal: h.requestPrincipal}, ops[0])
	op.Fiber(app.Group("/api/bot", auth), op.FiberOptions{Principal: h.requestPrincipal}, ops[1:]...)
}

// requestPrincipal describes the caller of a dashboard request after authentication. Handlers that
// need an account or role check them on the principal; it grants no account by itself.
func (h *apiHandlers) requestPrincipal(c *fiber.Ctx) (op.Principal, error) {
	user, _ := c.Locals("user").(string)
	level, _ := c.Locals("mcp_level").(string)
	roles, _ := c.Locals("accounts").(map[string]string)
	verified, _ := c.Locals(jwtVerifiedKey{}).(bool)
	expiry, _ := c.Locals(tokenExpiryKey{}).(time.Time)
	return op.Principal{User: user, Actor: user, Account: c.Get("X-Account"), Roles: roles, Verified: verified, TokenExpiry: expiry,
		Level: liveMCPLevel(level), IP: h.clientIP(c), Origin: c.Protocol() + "://" + c.Hostname()}, nil
}

// accountPrincipal is requestPrincipal for a request bound to an account this robot serves: the
// account must be granted to the login and available on this robot, or the request fails.
func (h *apiHandlers) accountPrincipal(c *fiber.Ctx) (op.Principal, error) {
	var p op.Principal
	err := h.withStatusAccount(c, func(account string) error {
		p, _ = h.requestPrincipal(c)
		p.Account = account
		return nil
	})
	return p, err
}

type connectTokensOut struct {
	Tokens  []pairing.View `json:"tokens"`
	Clients []string       `json:"clients"`
}

type connectRevokeIn struct {
	ID string `json:"id" validate:"required"`
}

type okOut struct {
	OK bool `json:"ok"`
}

// connectOps are the pairing routes of the dashboard; the first, the code exchange, is public.
func (h *apiHandlers) connectOps(cfg config.LiveMCPConfig) []op.Op {
	return []op.Op{
		op.Operation[*apiHandlers, pairing.ExchangeRequest, pairing.ExchangeResponse]{
			Meta: op.Meta{Name: "exchange_connect_code", Summary: "Exchange a pairing code for an MCP API key", Method: "POST",
				Path: "/connect/exchange", Level: op.Read, NoStore: true},
			Handle: func(ctx context.Context, h *apiHandlers, req pairing.ExchangeRequest) (pairing.ExchangeResponse, error) {
				p, _ := op.PrincipalFrom(ctx)
				return h.connectService().Redeem(req, p.IP)
			},
		}.Bind(h),
		op.Operation[*apiHandlers, pairing.CodeRequest, pairing.CodeResponse]{
			Meta: op.Meta{Name: "create_connect_code", Summary: "Create a single-use pairing code for an MCP client", Method: "POST",
				Path: "/connect/code", Level: op.Read, NoStore: true},
			Handle: func(ctx context.Context, h *apiHandlers, req pairing.CodeRequest) (pairing.CodeResponse, error) {
				return h.createConnectCode(ctx, cfg, req)
			},
		}.Bind(h),
		op.Operation[*apiHandlers, struct{}, connectTokensOut]{
			Meta: op.Meta{Name: "list_connect_tokens", Summary: "List the API keys created by the logged-in user", Path: "/connect/tokens",
				Level: op.Read, NoStore: true, Idempotent: true},
			Handle: func(ctx context.Context, h *apiHandlers, _ struct{}) (connectTokensOut, error) {
				p, _ := op.PrincipalFrom(ctx)
				tokens, err := h.connectService().Tokens(pairing.AudienceLive, p.User)
				return connectTokensOut{Tokens: tokens, Clients: pairing.Clients}, err
			},
		}.Bind(h),
		op.Operation[*apiHandlers, connectRevokeIn, okOut]{
			Meta: op.Meta{Name: "revoke_connect_token", Summary: "Revoke an API key created by the logged-in user", Method: "POST",
				Path: "/connect/revoke", Level: op.Read},
			Handle: func(ctx context.Context, h *apiHandlers, in connectRevokeIn) (okOut, error) {
				p, _ := op.PrincipalFrom(ctx)
				if !p.Verified {
					return okOut{}, &mcp.ToolError{Code: mcp.CodeUnauthorized, Stage: "authorization", Reason: "a fresh login is required"}
				}
				return okOut{OK: true}, h.connectService().Revoke(pairing.Creator{Name: p.User, Human: true}, pairing.AudienceLive, p.User, in.ID)
			},
		}.Bind(h),
	}
}

func (h *apiHandlers) createConnectCode(ctx context.Context, cfg config.LiveMCPConfig, req pairing.CodeRequest) (pairing.CodeResponse, error) {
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
	if wait, _ := guard.allow(guardCfg, p.IP, key); wait > 0 {
		return pairing.CodeResponse{}, &mcp.ToolError{Code: mcp.CodeRateLimited, Stage: "rate_limit", Reason: "too many attempts",
			Retryable: true, RetryAfterMS: int64(wait) * 1000}
	}
	if u == nil || !verifyAPIPassword(u, req.Password) {
		guard.fail(guardCfg, p.IP, key)
		return pairing.CodeResponse{}, &mcp.ToolError{Code: mcp.CodeUnauthorized, Stage: "authorization", Reason: "password required"}
	}
	guard.success(p.IP, key)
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
	scope := req.Scope
	if len(scope) == 0 {
		scope = []string{p.Account}
	}
	for _, a := range scope {
		if !strings.EqualFold(p.Roles[a], "admin") {
			return pairing.CodeResponse{}, forbidden("scope contains an account you do not administer")
		}
	}
	mcpURL := base + mcp.HTTPPath
	return h.connectService().Code(connect.Issue{
		Audience: pairing.AudienceLive, Request: req, Scope: scope, Account: p.Account,
		Creator:    pairing.Creator{Name: p.User, Human: true, MaxLevel: levelToPairing(min(liveMCPLevel(cfg.Level), liveMCPLevel(u.MCPLevel)))},
		ServerName: pairing.EntryName(pairing.AudienceLive, p.Account), URL: mcpURL,
		DefaultLabel: p.Account, ExchangeBase: base,
	})
}
