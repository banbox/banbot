package dev

import (
	"fmt"
	"slices"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg/errs"

	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/banbox/banbot/web/workspace/runcfg"
	"github.com/gofiber/contrib/websocket"
	"github.com/gofiber/fiber/v2"
)

func (s *DevServer) RegAPI(api fiber.Router) {
	doc := s.openAPIDoc()
	api.Get("/openapi.json", func(c *fiber.Ctx) error { return c.Type("json").Send(doc) })
	s.regSetupAPI(api)
	s.regConnectAPI(api)
	if s.setupOnly {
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
	s.wsMu.Lock()
	if s.stopped.Load() {
		s.wsMu.Unlock()
		_ = c.NetConn().SetDeadline(time.Now())
		_ = c.Close()
		return
	}
	s.wg.Add(1)
	s.wsMu.Unlock()
	defer s.wg.Done()
	s.serveWs(c)
}

func (s *DevServer) loadBacktestRunSpec(paths []string) (*config.RunSpec, *config.Config, []byte, error) {
	spec, err := config.LoadRunSpec(&config.CmdArgs{Configs: paths, NoDefault: true, DataDir: s.DataDir()}, false)
	if err != nil {
		return nil, nil, nil, err
	}
	u := spec.Config()
	if len(u.RunPolicy) == 0 {
		return nil, nil, nil, errs.NewMsg(errs.CodeParamRequired, "run_policy is required")
	}
	if s.backtestPreflight != nil {
		if err := s.backtestPreflight(spec); err != nil {
			return nil, nil, nil, err
		}
	} else if slices.Contains(spec.Engines(), config.EngineFactor) {
		return nil, nil, nil, fmt.Errorf("unified backtest preflight is not configured")
	}
	// This view supplies task-list metadata only. The runnable config remains
	// the complete RunSpec and reaches the ordinary unified backtest command.
	cfg := report.TaskConfig(spec)
	if slices.Contains(spec.Engines(), config.EngineTimeSeries) {
		if err := runcfg.ValidateTimeSeries(cfg); err != nil {
			return nil, nil, nil, err
		}
	}
	raw, exportErr := spec.EffectiveYAML(false)
	return spec, cfg, raw, exportErr
}
