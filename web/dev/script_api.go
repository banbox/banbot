package dev

import (
	"strconv"

	"github.com/banbox/banbot/web/scriptmcp"
	"github.com/gofiber/fiber/v2"
)

// regScriptAPI serves the script management page. The handlers share the MCP
// implementation in web/scriptmcp; the signed-in user is the confirming human.
func (s *DevServer) regScriptAPI(api fiber.Router) {
	g := api.Group("/script")
	env := func(c *fiber.Ctx) (*scriptmcp.Env, error) {
		if e := s.scriptEnv(); e != nil {
			return e, nil
		}
		return nil, fiber.NewError(fiber.StatusServiceUnavailable, "the script engine is not configured")
	}
	reply := func(c *fiber.Ctx, data any, err error) error {
		if err != nil {
			status, msg := scriptmcp.HTTPStatus(err)
			return fiber.NewError(status, msg)
		}
		return c.JSON(fiber.Map{"data": data})
	}
	g.Get("/list", func(c *fiber.Ctx) error {
		e, err := env(c)
		if err != nil {
			return err
		}
		data, err := e.APIList(c.UserContext())
		return reply(c, data, err)
	})
	g.Get("/history", func(c *fiber.Ctx) error {
		e, err := env(c)
		if err != nil {
			return err
		}
		data, err := e.APIHistory(c.UserContext(), c.Query("name"))
		return reply(c, data, err)
	})
	g.Get("/runs", func(c *fiber.Ctx) error {
		e, err := env(c)
		if err != nil {
			return err
		}
		limit, _ := strconv.Atoi(c.Query("limit"))
		before, _ := strconv.ParseInt(c.Query("before"), 10, 64)
		runs, _ := e.APIRuns(c.Query("name"), limit, before)
		return c.JSON(fiber.Map{"data": runs})
	})
	g.Get("/get", func(c *fiber.Ctx) error {
		e, err := env(c)
		if err != nil {
			return err
		}
		version, _ := strconv.Atoi(c.Query("version"))
		data, err := e.APIGet(c.UserContext(), c.Query("name"), version)
		return reply(c, data, err)
	})
	g.Post("/run", func(c *fiber.Ctx) error {
		e, err := env(c)
		if err != nil {
			return err
		}
		var req scriptmcp.RunRequest
		if c.BodyParser(&req) != nil {
			return fiber.NewError(fiber.StatusBadRequest, "invalid request body")
		}
		data, scriptErr, err := e.APIRun(c.UserContext(), req)
		if err != nil {
			return reply(c, nil, err)
		}
		if scriptErr != nil {
			return c.JSON(fiber.Map{"error": scriptErr})
		}
		return c.JSON(fiber.Map{"data": data})
	})
	type changeBody struct {
		Kind      string `json:"kind"`
		Name      string `json:"name"`
		Version   int    `json:"version"`
		Confirmed bool   `json:"confirmed"`
	}
	g.Post("/confirm_preview", func(c *fiber.Ctx) error {
		e, err := env(c)
		if err != nil {
			return err
		}
		var body changeBody
		if c.BodyParser(&body) != nil {
			return fiber.NewError(fiber.StatusBadRequest, "invalid request body")
		}
		data, err := e.APIPreview(c.UserContext(), body.Kind, body.Name, body.Version)
		return reply(c, data, err)
	})
	for _, kind := range []string{"activate", "rollback", "disable"} {
		g.Post("/"+kind, func(c *fiber.Ctx) error {
			e, err := env(c)
			if err != nil {
				return err
			}
			var body changeBody
			if c.BodyParser(&body) != nil {
				return fiber.NewError(fiber.StatusBadRequest, "invalid request body")
			}
			data, err := e.APIChange(c.UserContext(), kind, body.Name, body.Version, body.Confirmed)
			return reply(c, data, err)
		})
	}
}
