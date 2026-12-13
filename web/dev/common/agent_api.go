package common

import (
	"net"
	"strings"

	"github.com/gofiber/fiber/v2"
)

func (s *Core) CheckAgentLocalRequest(c *fiber.Ctx) error {
	host := string(c.Request().Header.Host())
	if !s.WebBasic {
		name, _, err := net.SplitHostPort(host)
		if err != nil {
			name = host
		}
		if ValidateWebAuth(name, "") != nil {
			return fiber.ErrForbidden
		}
	}
	// Basic credentials may be sent automatically by the browser.
	if origin := c.Get("Origin"); origin != "" && !strings.EqualFold(origin, c.Protocol()+"://"+host) {
		return fiber.ErrForbidden
	}
	switch c.Get("Sec-Fetch-Site") {
	case "", "none", "same-origin":
		return c.Next()
	default:
		return fiber.ErrForbidden
	}
}
