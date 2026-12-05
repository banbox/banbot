package dev

import (
	"fmt"

	"github.com/sasha-s/go-deadlock"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
)

// DataToolsManager 数据工具任务管理器
type DataToolsManager struct {
	running    bool
	runningMux deadlock.Mutex
}

type DataToolsArgs struct {
	Action      string `json:"action" validate:"required"`
	Folder      string `json:"folder"`
	Exchange    string `json:"exchange"`
	ExgReal     string `json:"exgReal"`
	Market      string `json:"market"`
	Exg         banexg.BanExchange
	Pairs       []string `json:"pairs"`
	Periods     []string `json:"periods"`
	StartMs     int64    `json:"startMs"`
	EndMs       int64    `json:"endMs"`
	Force       bool     `json:"force"`
	Concurrency int      `json:"concurrency"`
	Config      string   `json:"config"`
}

var validActions = map[string]bool{
	"download": true,
	"export":   true,
	"import":   true,
	"purge":    true,
	"correct":  true,
}

// StartTask 开始一个任务
func (m *DataToolsManager) StartTask() error {
	m.runningMux.Lock()
	defer m.runningMux.Unlock()

	if m.running {
		return fmt.Errorf("another task is running, please wait")
	}
	m.running = true
	return nil
}

// EndTask 结束任务
func (m *DataToolsManager) EndTask() {
	m.runningMux.Lock()
	m.running = false
	m.runningMux.Unlock()
}

func (s *DevServer) runDataTools(deps *data.RuntimeDeps, args *DataToolsArgs) *errs.Error {
	if s.maintenance == nil {
		return errs.NewMsg(errs.CodeParamRequired, "dev server maintenance runner is required")
	}
	tasks, weights := dataToolProgress(args.Action)
	pBar := utils.NewStagedPrg(tasks, weights)
	pBar.AddTrigger("", func(task string, progress float64) {
		s.BroadcastWS("", map[string]interface{}{"type": "heavyPrg", "name": task, "progress": progress})
	})
	return s.maintenance(s.ctx, deps, args, pBar)
}

func dataToolProgress(action string) ([]string, []float64) {
	switch action {
	case "download":
		return []string{"downKline"}, []float64{1}
	case "export":
		return []string{"holes", "kline"}, []float64{1, 5}
	case "import":
		return []string{"kline", "range"}, []float64{3, 1}
	case "purge":
		return []string{"purge"}, []float64{1}
	default:
		return []string{"syncTFs"}, []float64{1}
	}
}

// handleDataTools 处理数据工具请求
func (s *DevServer) handleDataTools(c *fiber.Ctx) error {
	var args = new(DataToolsArgs)
	if err := base.VerifyArg(c, args, base.ArgBody); err != nil {
		return err
	}
	code, message, err := s.startDataTool(args, nil, nil)
	if err != nil {
		return err
	}
	if code == 400 {
		return c.Status(400).JSON(fiber.Map{"msg": message})
	}
	return c.JSON(fiber.Map{"code": code, "msg": message})
}
