package live

import (
	"github.com/banbox/banbot/config"
	"github.com/gofiber/fiber/v2"
)

// regAuthenticatedBotAPI mounts the authenticated /api/bot group. Its OpenAPI document is generated
// from the operations mounted on it.
func (h *apiHandlers) regAuthenticatedBotAPI(app *fiber.App, auth fiber.Handler) {
	api := app.Group("/api/bot", auth)
	var cfg config.LiveMCPConfig
	if view := h.configView(); view != nil && view.APIServer != nil {
		cfg = view.APIServer.MCP
	}
	doc := h.openAPIDoc(cfg)
	api.Get("/openapi.json", func(c *fiber.Ctx) error {
		return h.withStatusAccount(c, func(string) error { return c.Type("json").Send(doc) })
	})
	h.regApiBiz(api)
}
