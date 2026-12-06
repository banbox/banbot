package live

import (
	"strconv"
	"strings"

	"github.com/banbox/banbot/web/scriptmcp"
	"github.com/gofiber/fiber/v2"
)

// regScriptAPI serves read-only script listings for the dashboard. State
// changes stay on the research side or behind operator approval.
func (h *apiHandlers) regScriptAPI(api fiber.Router) {
	read := func(fn func(c *fiber.Ctx, e *scriptmcp.Env) (any, error)) fiber.Handler {
		return func(c *fiber.Ctx) error {
			return h.withStatusAccount(c, func(string) error {
				e := h.scriptEnv()
				if e == nil {
					// Nodes without a script engine have no scripts.
					if strings.HasSuffix(c.Path(), "/list") || strings.HasSuffix(c.Path(), "/runs") {
						return c.JSON(fiber.Map{"data": []any{}})
					}
					return fiber.ErrNotFound
				}
				data, err := fn(c, e)
				if err != nil {
					status, msg := scriptmcp.HTTPStatus(err)
					return fiber.NewError(status, msg)
				}
				return c.JSON(fiber.Map{"data": data})
			})
		}
	}
	api.Get("/script/list", read(func(c *fiber.Ctx, e *scriptmcp.Env) (any, error) { return e.APIList(c.UserContext()) }))
	api.Get("/script/history", read(func(c *fiber.Ctx, e *scriptmcp.Env) (any, error) {
		return e.APIHistory(c.UserContext(), c.Query("name"))
	}))
	api.Get("/script/runs", read(func(c *fiber.Ctx, e *scriptmcp.Env) (any, error) {
		limit, _ := strconv.Atoi(c.Query("limit"))
		before, _ := strconv.ParseInt(c.Query("before"), 10, 64)
		runs, _ := e.APIRuns(c.Query("name"), limit, before)
		return runs, nil
	}))
	h.regScriptPreAuthAPI(api)
	api.Get("/script/get", read(func(c *fiber.Ctx, e *scriptmcp.Env) (any, error) {
		version, _ := strconv.Atoi(c.Query("version"))
		return e.APIGet(c.UserContext(), c.Query("name"), version)
	}))
}
