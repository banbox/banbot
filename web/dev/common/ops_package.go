package common

import (
	"context"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/pkg"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"go.uber.org/zap"
)

// PackageJournal records package builds as task center build tasks.
type PackageJournal struct{ S *Core }

func packageTaskInfo(req pkg.Request, name string) BuildTaskInfo {
	return BuildTaskInfo{BuildSummary: tasks.BuildSummary{OS: req.OS, Arch: req.Arch, Name: name}, Target: "deploy_package"}
}

func (j PackageJournal) Start(ctx context.Context, req pkg.Request, name string) int64 {
	info := packageTaskInfo(req, name)
	if task, err := j.S.RegisterBuildTask(ctx, &info); err == nil && task != nil {
		return task.ID
	}
	return 0
}

func (j PackageJournal) Finish(id int64, req pkg.Request, name string, outcome pkg.Outcome, message string) {
	info := packageTaskInfo(req, name)
	status := int64(ormu.BtStatusDone)
	switch outcome {
	case pkg.Failed:
		status, info.Error = ormu.BtStatusFail, tasks.SafeText(message)
	case pkg.Cancelled:
		status = tasks.StatusCancelled
	}
	if err := j.S.WriteBuildResult(id, status, &info); err != nil {
		j.S.Logger().Error("save deploy package task result", zap.Int64("task", id), zap.Error(err))
	}
}
