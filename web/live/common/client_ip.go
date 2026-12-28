package common

import (
	"net"
	"strings"

	"github.com/gofiber/fiber/v2"
)

// clientIP returns the caller IP. The configured trusted_proxy_header is honoured only when set; for
// multi-valued headers (X-Forwarded-For) the right-most entry, appended by the trusted proxy, is used.
func (h *Core) ClientIP(c *fiber.Ctx) string {
	if cfg := h.ConfigView(); cfg != nil && cfg.APIServer != nil {
		if name := strings.TrimSpace(cfg.APIServer.TrustedProxyHeader); name != "" {
			if v := strings.TrimSpace(c.Get(name)); v != "" {
				if i := strings.LastIndex(v, ","); i >= 0 {
					v = strings.TrimSpace(v[i+1:])
				}
				if ip := net.ParseIP(v); ip != nil {
					return ip.String()
				}
			}
		}
	}
	// the login guard and the pairing limiter keep the address
	return strings.Clone(c.IP())
}
