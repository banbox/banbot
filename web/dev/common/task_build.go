package common

import (
	"context"

	"github.com/banbox/banbot/orm/ormu"
	tasks "github.com/banbox/banbot/web/workspace/task"
)

const BuildTaskMode = tasks.ModeBuild

type (
	TaskCenterBuild = tasks.BuildSummary
	BuildTaskInfo   = tasks.BuildInfo
)

func (s *Core) RegisterBuildTask(ctx context.Context, info *BuildTaskInfo) (*ormu.Task, error) {
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return nil, connErr
	}
	defer conn.Close()
	return tasks.RegisterBuild(ctx, qu, info)
}

func (s *Core) WriteBuildResult(id, status int64, info *BuildTaskInfo) error {
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return connErr
	}
	defer conn.Close()
	return tasks.WriteBuild(context.WithoutCancel(s.Ctx), qu, id, status, info)
}
