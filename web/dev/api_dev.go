package dev

import (
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/workspace/devapi"
	"time"

	ddata "github.com/banbox/banbot/web/dev/data"
	"github.com/banbox/banbot/web/op"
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
	op.Fiber(api, op.FiberOptions{Principal: base.OwnerPrincipal}, s.editor.ScriptOps()...)
	s.tasks.RegTaskCenterAPI(api)
	s.deploy.RegDeployAPI(api)
	s.deploy.RegPackageAPI(api)
	op.Fiber(api, op.FiberOptions{Principal: base.OwnerPrincipal, Before: []fiber.Handler{httpguard.Guard(), httpguard.LimitBody(ddata.SeriesDownloadBodyLimit)}}, s.data.DiagnosticOps()...)
	httpguard.MountStrict(api, s.data.AuditOps(), httpguard.Guard())
}

func (s *DevServer) onWsDev(c *websocket.Conn) {
	s.WsMu.Lock()
	if s.Stopped.Load() {
		s.WsMu.Unlock()
		_ = c.NetConn().SetDeadline(time.Now())
		_ = c.Close()
		return
	}
	s.Wg.Add(1)
	s.WsMu.Unlock()
	defer s.Wg.Done()
	s.ServeWs(c)
}
