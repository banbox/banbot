package dev

import (
	"context"
	"sync"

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
	taskMu     sync.Mutex
	task       *maintenanceRun
}

type DataToolsArgs struct {
	Action string `json:"action" validate:"required"`
	Folder string `json:"folder"`
	// Market is the label of the runtime market a download / purge / correct works on. It may be empty when the
	// runtime has one market.
	Market string `json:"market"`
	// Exg is the data venue of that market; the server sets it.
	Exg         banexg.BanExchange `json:"-"`
	Pairs       []string           `json:"pairs"`
	Periods     []string           `json:"periods"`
	StartMs     int64              `json:"startMs"`
	EndMs       int64              `json:"endMs"`
	Force       bool               `json:"force"`
	Concurrency int                `json:"concurrency"`
	Config      string             `json:"config"`
	run         *maintenanceRun
}

// ReportMaintenanceStage updates the task center independently of the legacy
// WebSocket progress stages.
func (args *DataToolsArgs) ReportMaintenanceStage(stage string) {
	if args.run != nil {
		args.run.stage(stage)
	}
}

// AddMaintenanceRecords counts rows accepted by a successful storage write.
func (args *DataToolsArgs) AddMaintenanceRecords(count int64) {
	if args.run != nil {
		args.run.records(count)
	}
}

var validActions = map[string]bool{
	"download": true,
	"export":   true,
	"import":   true,
	"purge":    true,
	"correct":  true,
}

// EndTask 结束任务
func (m *DataToolsManager) EndTask() {
	m.runningMux.Lock()
	m.running = false
	m.runningMux.Unlock()
}

func (s *DevServer) runDataTools(ctx context.Context, deps *data.RuntimeDeps, args *DataToolsArgs) *errs.Error {
	if s.maintenance == nil {
		return errs.NewMsg(errs.CodeParamRequired, "dev server maintenance runner is required")
	}
	tasks, weights := dataToolProgress(args.Action)
	pBar := utils.NewStagedPrg(tasks, weights)
	pBar.AddTrigger("", func(task string, progress float64) {
		if args.run != nil {
			args.run.progress(progress)
		}
		s.BroadcastWS("", map[string]interface{}{"type": "heavyPrg", "name": task, "progress": progress})
	})
	return s.maintenance(ctx, deps, args, pBar)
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
	result, err := s.startDataTool(c.UserContext(), args, nil)
	if err != nil {
		return err
	}
	if result.code == 400 {
		return c.Status(400).JSON(fiber.Map{"msg": result.message})
	}
	response := fiber.Map{"code": result.code, "msg": result.message}
	if result.task != nil {
		response["task_id"] = result.task.ID
	}
	return c.JSON(response)
}
