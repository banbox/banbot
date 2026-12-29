package dev

import (
	"context"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/agent"
	"github.com/banbox/banbot/web/base"
	ddata "github.com/banbox/banbot/web/dev/data"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/confirm"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/banbox/banbot/web/workspace/httpguard"
	"github.com/gofiber/contrib/websocket"
	"github.com/gofiber/fiber/v2"
)

func (s *DevServer) RegAPI(api fiber.Router) {
	doc := s.openAPIDoc()
	api.Get("/openapi.json", func(c *fiber.Ctx) error { return c.Type("json").Send(doc) })
	s.deploy.RegSetupAPI(api)
	s.deploy.RegConnectAPI(api)
	if s.SetupOnly {
		return
	}
	op.Fiber(api, op.FiberOptions{Principal: base.OwnerPrincipal}, s.readOps()...)
	api.Get("/ws", websocket.New(s.onWsDev))
	s.research.RegFactorResearchAPI(api)
	devapi.MountOps(api, s.backtest.ReportFileOps())
	s.regBtOps(api)
	s.research.RegOptimizeAPI(api)
	s.regAgentAPI(api)
	s.regConfirmAPI(api)
	op.Fiber(api, op.FiberOptions{Principal: base.OwnerPrincipal}, s.editor.ScriptOps()...)
	s.tasks.RegTaskCenterAPI(api)
	s.deploy.RegDeployAPI(api)
	s.deploy.RegPackageAPI(api)
	op.Fiber(api, op.FiberOptions{Principal: base.OwnerPrincipal, Before: []fiber.Handler{httpguard.Guard(), httpguard.LimitBody(ddata.SeriesDownloadBodyLimit)}}, s.data.DiagnosticOps()...)
	httpguard.MountStrict(api, s.data.AuditOps(), httpguard.Guard())
}

func (s *DevServer) regAgentAPI(api fiber.Router) {
	var cfg *config.Config
	if s.Data != nil {
		cfg = s.Data.Config.View()
	}
	chat := agent.NewServer(s.Ctx, cfg)
	// The built-in assistant confirms in its conversation; every other caller of these tools is an MCP client.
	access := agent.Access{Registry: s.MCPRegistry(), Level: devapi.McpLevel(s.AgentWrite), Context: confirm.InUI(s.Ctx)}
	chat.EnableSessions(s.DataDir(), agent.Background{
		// The development workspace has one owner, whose authorization is the server's.
		Access: func(string, string) (agent.Access, bool) { return access, true },
		Task: func(ctx context.Context, id int64) (*ormu.Task, error) {
			qu, conn, err := s.Conn()
			if err != nil {
				return nil, err
			}
			defer conn.Close()
			return qu.GetTask(ctx, id)
		},
	})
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

func (s *DevServer) onWsDev(c *websocket.Conn) { s.Serve(c, &s.Stopped, &s.Wg) }
