package gwlink

import (
	"github.com/banbox/banbot/config"
	"github.com/gofiber/fiber/v2"
)

// regAuthenticatedBotAPI mounts the authenticated /api/bot group. Its OpenAPI document is generated
// from the operations mounted on it.
func (h *Link) RegAuthenticatedBotAPI(app *fiber.App, auth fiber.Handler) {
	api := app.Group("/api/bot", auth)
	var cfg config.LiveMCPConfig
	if view := h.ConfigView(); view != nil && view.APIServer != nil {
		cfg = view.APIServer.MCP
	}
	doc := h.openAPIDoc(cfg)
	api.Get("/openapi.json", func(c *fiber.Ctx) error {
		return h.WithStatusAccount(c, func(string) error { return c.Type("json").Send(doc) })
	})
	h.RegApiBiz(api)
}
