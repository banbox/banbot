package tasks

import (
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/common"
	ddata "github.com/banbox/banbot/web/dev/data"
	dedit "github.com/banbox/banbot/web/dev/editor"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/devapi"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/gofiber/fiber/v2"
)

type taskCenterRow = tasks.Row

type taskCenterDetail struct {
	taskCenterRow
	CanCancel   bool                         `json:"canCancel"`
	Error       string                       `json:"error,omitempty"`
	Log         string                       `json:"log,omitempty"`
	LogPartial  bool                         `json:"logPartial,omitempty"`
	Build       *common.TaskCenterBuild      `json:"build,omitempty"`
	Maintenance *ddata.TaskCenterMaintenance `json:"maintenance,omitempty"`
	Script      *dedit.ScriptRunInfo         `json:"script,omitempty"`
}

func (s *Handlers) RegTaskCenterAPI(api fiber.Router) {
	devapi.MountOps(api, []op.Op{s.editor.BuildArtifactOp()})
}

func (s *Handlers) researchTaskLog(task *ormu.Task) (string, bool) {
	return tasks.ResearchLog(s.DataDir(), task)
}
