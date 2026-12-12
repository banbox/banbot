package dev

import (
	"net"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/agent"
	"github.com/gofiber/fiber/v2"
)

func (s *DevServer) regAgentAPI(api fiber.Router) {
	var cfg *config.Config
	if s.Data != nil {
		cfg = s.Data.Config.View()
	}
	chat := agent.NewServer(s.ctx, cfg)
	access := agent.Access{Registry: s.MCPRegistry(), Level: mcpLevel(s.agentWrite)}
	chat.Mount(api, agent.Routes{
		With: func(handler func(*fiber.Ctx, agent.Access) error) fiber.Handler {
			return func(c *fiber.Ctx) error { return handler(c, access) }
		},
		Endpoint: func(agent.Access) agent.MCPSettings {
			endpoint := agent.MCPSettings{Enabled: s.mcpURL != "", URL: s.mcpURL, Auth: "none"}
			if endpoint.Enabled && s.webBasic {
				endpoint.Auth = "basic"
			}
			return endpoint
		},
		Guard: []fiber.Handler{s.checkAgentLocalRequest},
	})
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
