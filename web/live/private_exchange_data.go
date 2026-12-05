package live

import (
	"github.com/banbox/banbot/biz"
	"github.com/gofiber/fiber/v2"
)

func (h *apiHandlers) getPrivateExchangeData(c *fiber.Ctx) error {
	return h.withStatusAccount(c, func(_ string) error {
		return c.JSON(fiber.Map{"hub_credentials_required": h.hubCredentialsRequired()})
	})
}

func (h *apiHandlers) hubCredentialsRequired() bool {
	// Match the execution account precedence without fetching Hub metrics.
	return h.runtime() && h.deps.SharedExecution == nil &&
		(h.deps.HubOrderBridge != nil || biz.BoundHubAccountReader(*h.deps) != nil)
}
