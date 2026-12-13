package editor

import (
	"context"
	"errors"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/common"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

func (s *Handlers) buildOutputPath(raw, targetOS string) (string, error) {
	if raw == "" {
		return os.Executable()
	}
	if targetOS == "windows" && !strings.HasSuffix(raw, ".exe") {
		raw += ".exe"
	}
	path, err := s.ProjectPath(raw)
	if err != nil {
		return "", &editorError{Status: http.StatusBadRequest, Message: "Invalid build output path"}
	}
	dir := s.DataDir()
	if !strings.HasPrefix(raw, "$") && !strings.HasPrefix(raw, "@") {
		dir, err = s.GetRootDir()
		if err != nil {
			return "", err
		}
	}
	root, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return "", err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil || !common.PathWithin(parent, root) {
		return "", &editorError{Status: http.StatusBadRequest, Message: "Invalid build output directory"}
	}
	path = filepath.Join(parent, filepath.Base(path))
	if info, err := os.Lstat(path); (err == nil && !info.Mode().IsRegular()) || (err != nil && !errors.Is(err, os.ErrNotExist)) {
		return "", &editorError{Status: http.StatusBadRequest, Message: "Invalid build output file"}
	}
	return path, nil
}

func (s *Handlers) registerBuildTask(ctx context.Context, info *common.BuildTaskInfo) (*ormu.Task, error) {
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return nil, connErr
	}
	defer conn.Close()
	return tasks.RegisterBuild(ctx, qu, info)
}

func (s *Handlers) finishBuildTask(id int64, info *common.BuildTaskInfo, output []byte, outputPath string, buildErr error) {
	if err := s.writeBuildResult(id, info.Finish(output, outputPath, buildErr), info); err != nil {
		s.Logger().Error("save build task result", zap.Int64("task", id), zap.Error(err))
	}
}

func (s *Handlers) writeBuildResult(id, status int64, info *common.BuildTaskInfo) error {
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return connErr
	}
	defer conn.Close()
	return tasks.WriteBuild(context.Background(), qu, id, status, info)
}

func (s *Handlers) buildTaskDetails(task *ormu.Task) (*common.TaskCenterBuild, string, string, bool) {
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
	path, err := s.buildOutputPath(info.Target, info.OS)
	if err != nil || filepath.Base(path) != info.Name {
		return nil, fiber.ErrNotFound
	}
	base := filepath.Dir(path)
	if info.Target != "" {
		base = s.DataDir()
		if !strings.HasPrefix(info.Target, "$") && !strings.HasPrefix(info.Target, "@") {
			if base, err = s.GetRootDir(); err != nil {
				return nil, fiber.ErrNotFound
			}
		}
	}
	file, err := info.OpenArtifact(base, path)
	if err != nil {
		return nil, fiber.ErrNotFound
	}
	return file, nil
}

func (s *Handlers) getBuildArtifact(c *fiber.Ctx) error {
	id, err := strconv.ParseInt(c.Query("id"), 10, 64)
	if err != nil {
		return fiber.NewError(fiber.StatusBadRequest, "invalid task ID")
	}
	task, err := s.LookupCenterTask(c.UserContext(), id)
	if err != nil {
		return err
	}
	info, ok := tasks.ParseBuild(task)
	if task.Mode != common.BuildTaskMode || task.Status != ormu.BtStatusDone || !ok || !info.Artifact {
		return fiber.ErrNotFound
	}
	file, err := s.openBuildArtifact(info)
	if err != nil {
		return err
	}
	c.Set(fiber.HeaderCacheControl, "no-store")
	c.Set(fiber.HeaderContentDisposition, mime.FormatMediaType("attachment", map[string]string{"filename": info.Name}))
	c.Set(fiber.HeaderContentType, fiber.MIMEOctetStream)
	return c.SendStream(file)
}
