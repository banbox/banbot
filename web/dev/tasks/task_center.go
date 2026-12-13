package tasks

import (
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/common"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/gofiber/fiber/v2"
)

type taskCenterRow = tasks.Row

type taskCenterDetail struct {
	taskCenterRow
	CanCancel   bool                    `json:"canCancel"`
	Error       string                  `json:"error,omitempty"`
	Log         string                  `json:"log,omitempty"`
	LogPartial  bool                    `json:"logPartial,omitempty"`
	Build       *common.TaskCenterBuild `json:"build,omitempty"`
	Maintenance *taskCenterMaintenance  `json:"maintenance,omitempty"`
	Script      *scriptRunInfo          `json:"script,omitempty"`
}

func (s *Handlers) regTaskCenterAPI(api fiber.Router) {
	api.Get("/task_artifact", s.getBuildArtifact)
}

func (s *Handlers) researchTaskLog(task *ormu.Task) (string, bool) {
	return tasks.ResearchLog(s.DataDir(), task)
}
