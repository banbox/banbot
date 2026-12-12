package live

import (
	"strings"

	"github.com/gofiber/fiber/v2"
)

// withApprovalAccess runs fn for a dashboard login bound to an account this robot serves; admin reports the
// login's admin role on that account. It serves the Fiber-only kill switch routes.
func (h *apiHandlers) withApprovalAccess(c *fiber.Ctx, fn func(account, user string, admin bool) error) error {
	user, _ := c.Locals("user").(string)
	roles, _ := c.Locals("accounts").(map[string]string)
	if user == "" || roles == nil {
		return fiber.ErrUnauthorized
	}
	c.Set(fiber.HeaderCacheControl, "no-store")
	return h.withStatusAccount(c, func(account string) error {
		return fn(account, user, strings.EqualFold(roles[account], "admin"))
	})
}
