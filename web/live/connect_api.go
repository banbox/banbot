package live

import (
	"encoding/json"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/banbox/banexg/utils"
	"github.com/gofiber/fiber/v2"
)

var liveConnectStores sync.Map // data dir -> *pairing.Store

func (h *apiHandlers) connectStore() (*pairing.Store, error) {
	if !h.runtime() || h.deps.Config == nil || h.deps.Config.DataDir == "" {
		return nil, fiber.NewError(fiber.StatusServiceUnavailable, "token store is unavailable")
	}
	dir := h.deps.Config.DataDir
	if v, ok := liveConnectStores.Load(dir); ok {
		return v.(*pairing.Store), nil
	}
	store, err := pairing.OpenStore(filepath.Join(dir, "mcp", "tokens.json"), pairing.Policy{})
	if err != nil {
		return nil, fiber.NewError(fiber.StatusInternalServerError, "token store is unavailable")
	}
	v, _ := liveConnectStores.LoadOrStore(dir, store)
	return v.(*pairing.Store), nil
}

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
	// The pairing code is the credential here, so no login is required.
	app.Post("/api/connect/exchange", h.postConnectExchange)
	g := app.Group("/api/bot/connect", auth)
	g.Post("/code", func(c *fiber.Ctx) error { return h.postConnectCode(c, cfg) })
	g.Get("/tokens", h.getConnectTokens)
	g.Post("/revoke", h.postConnectRevoke)
}

func (h *apiHandlers) postConnectExchange(c *fiber.Ctx) error {
	store, err := h.connectStore()
	if err != nil {
		return err
	}
	var req pairing.ExchangeRequest
	if json.Unmarshal(c.Body(), &req) != nil || len(c.Body()) > 4096 {
		return fiber.NewError(fiber.StatusBadRequest, "invalid request")
	}
	c.Set(fiber.HeaderCacheControl, "no-store")
	resp, err := store.Redeem(req, h.clientIP(c))
	if err != nil {
		if rl, ok := err.(*pairing.RateLimitError); ok {
			c.Set(fiber.HeaderRetryAfter, strconv.Itoa(int(rl.RetryAfter.Seconds())+1))
		}
		return fiber.NewError(pairing.HTTPStatus(err), err.Error())
	}
	return c.JSON(resp)
}

func (h *apiHandlers) postConnectCode(c *fiber.Ctx, cfg config.LiveMCPConfig) error {
	if _, ok := c.Locals(jwtVerifiedKey{}).(bool); !ok {
		return fiber.ErrUnauthorized
	}
	user, _ := c.Locals("user").(string)
	account := c.Get("X-Account")
	roles, _ := c.Locals("accounts").(map[string]string)
	if account == "" || user == "" {
		return fiber.NewError(fiber.StatusBadRequest, "header `X-Account` missing")
	}
	if !strings.EqualFold(roles[account], "admin") {
		return fiber.NewError(fiber.StatusForbidden, "admin account role required")
	}
	var req pairing.CodeRequest
	if json.Unmarshal(c.Body(), &req) != nil || len(c.Body()) > 8192 {
		return fiber.NewError(fiber.StatusBadRequest, "invalid request")
	}
	level, client, ttl, err := req.Resolve()
	if err != nil {
		return fiber.NewError(fiber.StatusBadRequest, err.Error())
	}
	// A person must re-enter the password; a stolen session cannot mint keys.
	u := h.apiUser(user)
	guard, guardCfg, ip := h.stratLimiter(), h.guardConfig(), h.clientIP(c)
	key := "connect:" + user
	if wait, _ := guard.allow(guardCfg, ip, key); wait > 0 {
		c.Set(fiber.HeaderRetryAfter, strconv.Itoa(wait))
		return fiber.NewError(fiber.StatusTooManyRequests, "too many attempts")
	}
	if u == nil || !verifyAPIPassword(u, req.Password) {
		guard.fail(guardCfg, ip, key)
		return fiber.NewError(fiber.StatusUnauthorized, "password required")
	}
	guard.success(ip, key)
	if !cfg.Enable {
		return fiber.NewError(fiber.StatusConflict, "MCP is not enabled on this robot (api_server.mcp.enable)")
	}
	creator := pairing.Creator{Name: user, Human: true,
		MaxLevel: levelToPairing(min(liveMCPLevel(cfg.Level), liveMCPLevel(u.MCPLevel)))}
	base := ""
	if req.BaseURL != "" {
		if base, err = pairing.ValidBaseURL(req.BaseURL); err != nil {
			return fiber.NewError(fiber.StatusBadRequest, err.Error())
		}
	} else {
		base = c.Protocol() + "://" + c.Hostname()
	}
	scope := req.Scope
	if len(scope) == 0 {
		scope = []string{account}
	}
	for _, a := range scope {
		if !strings.EqualFold(roles[a], "admin") {
			return fiber.NewError(fiber.StatusForbidden, "scope contains an account you do not administer")
		}
	}
	store, err := h.connectStore()
	if err != nil {
		return err
	}
	name := pairing.EntryName(pairing.AudienceLive, account)
	label := req.Label
	if label == "" {
		label = pairing.ClientTitle(client) + " " + account
	}
	mcpURL := base + mcp.HTTPPath
	code, err := store.NewCode(creator,
		pairing.Spec{Label: label, Level: level, Audience: pairing.AudienceLive, Scope: scope, TTL: ttl},
		pairing.Connection{ServerName: name, URL: mcpURL, Account: account})
	if err != nil {
		return fiber.NewError(pairing.HTTPStatus(err), err.Error())
	}
	tokenTTL, _ := store.Policy().TTL(level, ttl)
	c.Set(fiber.HeaderCacheControl, "no-store")
	return c.JSON(pairing.CodeResponse{Code: code.Value, ExpiresAt: code.ExpiresAt, TokenTTLSeconds: int64(tokenTTL.Seconds()),
		Level: level.String(), Role: pairing.AudienceLive, Client: client, ServerName: name, URL: mcpURL,
		Prompt: pairing.BuildPrompt(pairing.PromptSpec{Lang: req.Lang, Role: pairing.AudienceLive, ServerName: name,
			URL: mcpURL, Code: code.Value, Client: client, Level: level, ExpiresAt: code.ExpiresAt,
			Account: account, ExchangeBase: base})})
}

func (h *apiHandlers) getConnectTokens(c *fiber.Ctx) error {
	user, _ := c.Locals("user").(string)
	store, err := h.connectStore()
	if err != nil {
		return err
	}
	views, err := store.List()
	if err != nil {
		return fiber.NewError(fiber.StatusInternalServerError, "token store is unavailable")
	}
	out := views[:0:0]
	for _, v := range views {
		if v.Audience == pairing.AudienceLive && v.Owner == user {
			out = append(out, v)
		}
	}
	c.Set(fiber.HeaderCacheControl, "no-store")
	return c.JSON(fiber.Map{"tokens": out, "clients": pairing.Clients})
}

func (h *apiHandlers) postConnectRevoke(c *fiber.Ctx) error {
	if _, ok := c.Locals(jwtVerifiedKey{}).(bool); !ok {
		return fiber.ErrUnauthorized
	}
	user, _ := c.Locals("user").(string)
	var req struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(c.Body(), &req) != nil || req.ID == "" {
		return fiber.NewError(fiber.StatusBadRequest, "id is required")
	}
	store, err := h.connectStore()
	if err != nil {
		return err
	}
	views, _ := store.List()
	for _, v := range views {
		if v.ID == req.ID && v.Owner == user && v.Audience == pairing.AudienceLive {
			if err := store.Revoke(pairing.Creator{Name: user, Human: true}, req.ID); err != nil {
				return fiber.NewError(pairing.HTTPStatus(err), err.Error())
			}
			return c.JSON(fiber.Map{"ok": true})
		}
	}
	return fiber.NewError(fiber.StatusNotFound, "token not found")
}
