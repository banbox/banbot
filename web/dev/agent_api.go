package dev

import (
	"context"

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
