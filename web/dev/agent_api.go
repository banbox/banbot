package dev

import (
	"context"
	"net"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/kb"
	"github.com/banbox/banbot/web/agent"
	"github.com/banbox/banbot/web/mcp"
	"github.com/gofiber/fiber/v2"
)

func (s *DevServer) regAgentAPI(api fiber.Router) {
	var cfg *config.Config
	if s.Data != nil {
		cfg = s.Data.Config.View()
	}
	chat := agent.NewServer(s.ctx, cfg)
	access := agent.Access{Registry: s.MCPRegistry(), Level: mcpLevel(s.agentWrite)}
	api.Get("/agent/status", func(c *fiber.Ctx) error { return chat.Status(c, access) })
	api.Post("/agent/chat", func(c *fiber.Ctx) error { return chat.Chat(c, access) })
	api.Post("/agent/ui_result", func(c *fiber.Ctx) error { return chat.UIResult(c, access) })
	api.Get("/agent/settings", s.checkAgentLocalRequest, func(c *fiber.Ctx) error {
		endpoint := agent.MCPSettings{Enabled: s.mcpURL != "", URL: s.mcpURL, Auth: "none"}
		if endpoint.Enabled && s.webBasic {
			endpoint.Auth = "basic"
		}
		return chat.Settings(c, access, endpoint)
	})
	api.Post("/agent/model_test", s.checkAgentLocalRequest, chat.ModelTest)
}

func (s *DevServer) checkAgentLocalRequest(c *fiber.Ctx) error {
	host := string(c.Request().Header.Host())
	if !s.webBasic {
		name, _, err := net.SplitHostPort(host)
		if err != nil {
			name = host
		}
		if validateWebAuth(name, "") != nil {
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

func registerMCPSkills(r *mcp.Registry) {
	type skillArgs struct {
		Name string `json:"name" jsonschema:"Skill name from list_skills"`
	}
	mcp.Register(r, "list_skills", "List built-in Banbot workflows", mcp.Read,
		func(_ context.Context, _ struct{}, _ *mcp.Source) (any, error) { return kb.ListSkills(), nil })
	mcp.Register(r, "get_skill", "Read a built-in Banbot workflow", mcp.Read,
		func(_ context.Context, args skillArgs, _ *mcp.Source) (any, error) {
			content, err := kb.GetSkill(args.Name)
			if err != nil {
				return "", mcpError("lookup", "name", err.Error())
			}
			return content, nil
		})
}
