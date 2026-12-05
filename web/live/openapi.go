package live

import (
	"github.com/banbox/banbot/web/openapi"
	"github.com/gofiber/fiber/v2"
)

func (h *apiHandlers) regAuthenticatedBotAPI(app *fiber.App, auth fiber.Handler) {
	api := app.Group("/api/bot", auth)
	doc := botOpenAPI()
	api.Get("/openapi.json", func(c *fiber.Ctx) error {
		return h.withStatusAccount(c, func(string) error { return c.JSON(doc) })
	})
	h.regApiBiz(api)
}

func botOpenAPI() map[string]any {
	const unauthorized = "Missing or invalid JWT, unknown user, or source IP denied"
	paths := map[string]any{
		"/api/bot/version": openapi.GET("getBotVersion", "Get the BanBot software version",
			openapi.Object(map[string]openapi.Schema{"version": {"type": "string"}}, "version"), nil,
			map[string]string{"401": unauthorized}),
		"/api/bot/risk_summary": openapi.GET("getRiskSummary", "Get risk metrics for the selected account", riskSummarySchema(), []map[string]any{
			{"in": "header", "name": "X-Account", "required": true, "schema": openapi.Schema{"type": "string"},
				"description": "Account authorized for the JWT user and served by this robot."},
		}, map[string]string{
			"400": "Missing X-Account header", "401": unauthorized,
			"403": "Account unauthorized or unavailable on this robot",
		}),
	}
	return openapi.Document("BanBot Live Read API", "1.0.0", paths, openapi.Schemes{
		"botJWT": {
			"type": "apiKey", "in": "header", "name": "X-Authorization",
			"description": "Send Bearer followed by a space and the JWT.",
		},
	})
}

func riskSummarySchema() openapi.Schema {
	amount := openapi.Schema{"type": "string", "nullable": true, "description": "Decimal value encoded as a string."}
	metric := openapi.Schema{"type": "number", "format": "double", "nullable": true}
	position := openapi.Object(map[string]openapi.Schema{
		"instrument": {"type": "string"},
		"direction":  {"type": "string", "enum": []string{"long", "short"}},
		"notional":   amount,
	}, "instrument", "direction", "notional")
	return openapi.Object(map[string]openapi.Schema{
		"currency":         {"type": "string"},
		"gross_exposure":   amount,
		"positions":        {"type": "array", "items": position, "nullable": true},
		"margin_used":      metric,
		"daily_drawdown":   metric,
		"account_drawdown": metric,
		"entry_enabled":    {"type": "boolean", "nullable": true},
		"entry_until_ms":   {"type": "integer", "format": "int64"},
	}, "currency", "gross_exposure", "positions", "margin_used", "daily_drawdown", "account_drawdown", "entry_enabled", "entry_until_ms")
}
