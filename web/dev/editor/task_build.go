package editor

import (
	"context"
	"github.com/banbox/banbot/web/workspace/devapi"
	"os"
	"path/filepath"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/op"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

func (s *Handlers) FinishBuildTask(id int64, info *common.BuildTaskInfo, output []byte, outputPath string, buildErr error) {
	if err := s.WriteBuildResult(id, info.Finish(output, outputPath, buildErr), info); err != nil {
		s.Logger().Error("save build task result", zap.Int64("task", id), zap.Error(err))
	}
}

func (s *Handlers) BuildTaskDetails(task *ormu.Task) (*common.TaskCenterBuild, string, string, bool) {
	info, ok := tasks.ParseBuild(task)
	if !ok {
		return nil, "", "", false
	}
	if info.Artifact {
		file, err := s.openBuildArtifact(info)
		info.Artifact = err == nil
		if file != nil {
			file.Close()
		}
	}
	return &info.BuildSummary, tasks.SafeText(info.Error), tasks.SafeText(info.Log), info.Partial
}

func (s *Handlers) openBuildArtifact(info *common.BuildTaskInfo) (*os.File, error) {
	path, err := s.Project().BuildOutput(info.Target, info.OS)
	if err != nil || filepath.Base(path) != info.Name {
		return nil, fiber.ErrNotFound
	}
	base, err := s.Project().BuildArtifactBase(info.Target, path)
	if err != nil {
		return nil, fiber.ErrNotFound
	}
	file, err := info.OpenArtifact(base, path)
	if err != nil {
		return nil, fiber.ErrNotFound
	}
	return file, nil
}

type buildArtifactIn struct {
	ID int64 `json:"id" query:"id" validate:"required,gt=0"`
}

// BuildArtifactOp downloads the artifact of a finished build task.
func (s *Handlers) BuildArtifactOp() op.Op {
	return devapi.Bind(s, devapi.ReadMeta("get_task_artifact", "/task_artifact", "Download the artifact of a finished build task"),
		func(ctx context.Context, in buildArtifactIn) (op.Reply, error) {
			task, err := s.LookupCenterTask(ctx, in.ID)
			if err != nil {
				return nil, err
			}
			info, ok := tasks.ParseBuild(task)
			if task.Mode != common.BuildTaskMode || task.Status != ormu.BtStatusDone || !ok || !info.Artifact {
				return nil, fiber.ErrNotFound
			}
			file, err := s.openBuildArtifact(info)
			if err != nil {
				return nil, err
			}
			return op.Stream{ContentType: fiber.MIMEOctetStream, Filename: info.Name, NoStore: true, Body: file}, nil
		})
}
