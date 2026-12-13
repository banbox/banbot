package dev

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/agent"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/gofiber/fiber/v2"
)

func (s *DevServer) regAgentAPI(api fiber.Router) {
	var cfg *config.Config
	if s.Data != nil {
		cfg = s.Data.Config.View()
	}
	chat := agent.NewServer(s.Ctx, cfg)
	access := agent.Access{Registry: s.MCPRegistry(), Level: mcpLevel(s.AgentWrite)}
	chat.Mount(api, agent.Routes{
		With: func(handler func(*fiber.Ctx, agent.Access) error) fiber.Handler {
			return func(c *fiber.Ctx) error { return handler(c, access) }
		},
		Endpoint: func(agent.Access) agent.MCPSettings {
			endpoint := agent.MCPSettings{Enabled: s.McpURL != "", URL: s.McpURL, Auth: "none"}
			if endpoint.Enabled && s.WebBasic {
				endpoint.Auth = "basic"
			}
			return endpoint
		},
		Guard: []fiber.Handler{devapi.AgentLocalGuard(s.WebBasic)},
	})
}
