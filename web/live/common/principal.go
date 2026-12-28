package common

import (
	"strings"
	"time"

	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

// requestPrincipal describes the caller of a dashboard request after authentication. Handlers that
// need an account or role check them on the principal; it grants no account by itself.
func (h *Core) RequestPrincipal(c *fiber.Ctx) (op.Principal, error) {
	user, _ := c.Locals("user").(string)
	level, _ := c.Locals("mcp_level").(string)
	roles, _ := c.Locals("accounts").(map[string]string)
	verified, _ := c.Locals(JwtVerifiedKey{}).(bool)
	expiry, _ := c.Locals(TokenExpiryKey{}).(time.Time)
	return op.Principal{User: user, Actor: user, Account: strings.Clone(c.Get("X-Account")), Roles: roles, Verified: verified, TokenExpiry: expiry,
		Level: LiveMCPLevel(level), IP: h.ClientIP(c), Origin: strings.Clone(c.Protocol() + "://" + c.Hostname())}, nil
}

// accountPrincipal is requestPrincipal for a request bound to an account this robot serves: the
// account must be granted to the login and available on this robot, or the request fails.
func (h *Core) AccountPrincipal(c *fiber.Ctx) (op.Principal, error) {
	var p op.Principal
	err := h.WithStatusAccount(c, func(account string) error {
		p, _ = h.RequestPrincipal(c)
		p.Account = account
		return nil
	})
	return p, err
}
