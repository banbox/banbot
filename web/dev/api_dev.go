package dev

import (
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/contrib/websocket"
	"github.com/gofiber/fiber/v2"
	"time"
)

func (s *DevServer) RegAPI(api fiber.Router) {
	doc := s.openAPIDoc()
	api.Get("/openapi.json", func(c *fiber.Ctx) error { return c.Type("json").Send(doc) })
	s.regSetupAPI(api)
	s.regConnectAPI(api)
	if s.SetupOnly {
		return
	}
	op.Fiber(api, op.FiberOptions{}, s.readOps()...)
	api.Get("/ws", websocket.New(s.onWsDev))
	s.regFactorResearchAPI(api)
	api.Get("/bt_html", s.getBtHtml)
	api.Get("/download", s.handleDownload)
	api.Get("/compare_assets", s.getCompareAssets)
	s.regBtOps(api)
	s.regOptimizeAPI(api)
	s.regAgentAPI(api)
	op.Fiber(api, op.FiberOptions{}, s.scriptOps()...)
	s.regTaskCenterAPI(api)
	s.regDeployAPI(api)
	s.regPackageAPI(api)
	op.Fiber(api, op.FiberOptions{Before: []fiber.Handler{diagnosticGuard(), limitBody(seriesDownloadBodyLimit)}}, s.diagnosticOps()...)
	mountStrictWith(api, s.auditOps(), diagnosticGuard())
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
