package dev

import (
	"time"

	ddata "github.com/banbox/banbot/web/dev/data"
	"github.com/banbox/banbot/web/op"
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
	op.Fiber(api, op.FiberOptions{}, s.readOps()...)
	api.Get("/ws", websocket.New(s.onWsDev))
	s.research.RegFactorResearchAPI(api)
	api.Get("/bt_html", s.backtest.GetBtHtml)
	api.Get("/download", s.backtest.HandleDownload)
	api.Get("/compare_assets", s.backtest.GetCompareAssets)
	s.regBtOps(api)
	s.research.RegOptimizeAPI(api)
	s.regAgentAPI(api)
	op.Fiber(api, op.FiberOptions{}, s.editor.ScriptOps()...)
	s.tasks.RegTaskCenterAPI(api)
	s.deploy.RegDeployAPI(api)
	s.deploy.RegPackageAPI(api)
	op.Fiber(api, op.FiberOptions{Before: []fiber.Handler{ddata.DiagnosticGuard(), ddata.LimitBody(ddata.SeriesDownloadBodyLimit)}}, s.data.DiagnosticOps()...)
	ddata.MountStrictWith(api, s.data.AuditOps(), ddata.DiagnosticGuard())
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
