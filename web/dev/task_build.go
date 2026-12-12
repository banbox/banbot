package dev

import (
	"context"
	"encoding/json"
	"errors"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	tasks "github.com/banbox/banbot/web/workspace/task"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

const buildTaskMode = "build"

var buildPlatform = regexp.MustCompile(`^[a-z0-9]{1,24}$`)

type taskCenterBuild struct {
	OS       string `json:"os"`
	Arch     string `json:"arch"`
	Name     string `json:"name"`
	Artifact bool   `json:"artifact"`
}

type buildTaskInfo struct {
	taskCenterBuild
	Target  string `json:"target"`
	Size    int64  `json:"size,omitempty"`
	ModTime int64  `json:"modTime,omitempty"`
	Log     string `json:"log,omitempty"`
	Partial bool   `json:"partial,omitempty"`
	Error   string `json:"error,omitempty"`
}

func (s *DevServer) buildOutputPath(raw, targetOS string) (string, error) {
	if raw == "" {
		return os.Executable()
	}
	if targetOS == "windows" && !strings.HasSuffix(raw, ".exe") {
		raw += ".exe"
	}
	path, err := s.parsePath(raw)
	if err != nil {
		return "", &editorError{Status: http.StatusBadRequest, Message: "Invalid build output path"}
	}
	dir := s.DataDir()
	if !strings.HasPrefix(raw, "$") && !strings.HasPrefix(raw, "@") {
		dir, err = s.getRootDir()
		if err != nil {
			return "", err
		}
	}
	root, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return "", err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil || !pathWithin(parent, root) {
		return "", &editorError{Status: http.StatusBadRequest, Message: "Invalid build output directory"}
	}
	path = filepath.Join(parent, filepath.Base(path))
	if info, err := os.Lstat(path); (err == nil && !info.Mode().IsRegular()) || (err != nil && !errors.Is(err, os.ErrNotExist)) {
		return "", &editorError{Status: http.StatusBadRequest, Message: "Invalid build output file"}
	}
	return path, nil
}

func (s *DevServer) registerBuildTask(ctx context.Context, info *buildTaskInfo) (*ormu.Task, error) {
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return nil, connErr
	}
	defer conn.Close()
	raw, err := json.Marshal(info)
	if err != nil {
		return nil, err
	}
	return qu.AddTask(ctx, ormu.AddTaskParams{
		Mode: buildTaskMode, CreateAt: time.Now().UnixMilli(), Status: ormu.BtStatusRunning, Info: string(raw),
	})
}

func (s *DevServer) finishBuildTask(id int64, info *buildTaskInfo, output []byte, outputPath string, buildErr error) {
	info.Log, info.Partial = tasks.LogTail(string(output), false)
	status := int64(ormu.BtStatusDone)
	if buildErr != nil {
		status, info.Error = ormu.BtStatusFail, tasks.SafeText(buildErr.Error())
	} else if stat, err := os.Lstat(outputPath); err == nil && stat.Mode().IsRegular() {
		info.Artifact, info.Size, info.ModTime = true, stat.Size(), stat.ModTime().UnixNano()
	}
	if err := s.writeBuildResult(id, status, info); err != nil {
		s.logger().Error("save build task result", zap.Int64("task", id), zap.Error(err))
	}
}

func (s *DevServer) writeBuildResult(id, status int64, info *buildTaskInfo) error {
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return connErr
	}
	defer conn.Close()
	raw, err := json.Marshal(info)
	if err != nil {
		return err
	}
	return qu.UpdateTask(context.Background(), ormu.UpdateTaskParams{ID: id, Status: status, Progress: 1, Info: string(raw)})
}

func (s *DevServer) buildTaskDetails(task *ormu.Task) (*taskCenterBuild, string, string, bool) {
	var info buildTaskInfo
	if json.Unmarshal([]byte(task.Info), &info) != nil {
		return nil, "", "", false
	}
	if info.Artifact {
		file, err := s.openBuildArtifact(&info)
		info.Artifact = err == nil
		if file != nil {
			file.Close()
		}
	}
	return &info.taskCenterBuild, tasks.SafeText(info.Error), tasks.SafeText(info.Log), info.Partial
}

func (s *DevServer) openBuildArtifact(info *buildTaskInfo) (*os.File, error) {
	path, err := s.buildOutputPath(info.Target, info.OS)
	if err != nil || filepath.Base(path) != info.Name {
		return nil, fiber.ErrNotFound
	}
	// Reopen through the relevant root so a changed directory or symlink
	// cannot redirect retrieval outside the workspace.
	base := filepath.Dir(path)
	if info.Target != "" {
		base = s.DataDir()
		if !strings.HasPrefix(info.Target, "$") && !strings.HasPrefix(info.Target, "@") {
			base, err = s.getRootDir()
			if err != nil {
				return nil, fiber.ErrNotFound
			}
		}
	}
	base, err = filepath.EvalSymlinks(base)
	if err != nil {
		return nil, fiber.ErrNotFound
	}
	rel, err := filepath.Rel(base, path)
	if err != nil || !filepath.IsLocal(rel) {
		return nil, fiber.ErrNotFound
	}
	root, err := os.OpenRoot(base)
	if err != nil {
		return nil, fiber.ErrNotFound
	}
	defer root.Close()
	file, err := root.Open(rel)
	if err != nil {
		return nil, fiber.ErrNotFound
	}
	stat, err := file.Stat()
	if err != nil || !stat.Mode().IsRegular() || stat.Size() != info.Size || stat.ModTime().UnixNano() != info.ModTime {
		file.Close()
		return nil, fiber.ErrNotFound
	}
	return file, nil
}

func (s *DevServer) getBuildArtifact(c *fiber.Ctx) error {
	id, err := strconv.ParseInt(c.Query("id"), 10, 64)
	if err != nil {
		return fiber.NewError(fiber.StatusBadRequest, "invalid task ID")
	}
	task, err := s.lookupCenterTask(c.UserContext(), id)
	if err != nil {
		return err
	}
	var info buildTaskInfo
	if task.Mode != buildTaskMode || task.Status != ormu.BtStatusDone ||
		json.Unmarshal([]byte(task.Info), &info) != nil || !info.Artifact {
		return fiber.ErrNotFound
	}
	file, err := s.openBuildArtifact(&info)
	if err != nil {
		return err
	}
	c.Set(fiber.HeaderCacheControl, "no-store")
	c.Set(fiber.HeaderContentDisposition, mime.FormatMediaType("attachment", map[string]string{"filename": info.Name}))
	c.Set(fiber.HeaderContentType, fiber.MIMEOctetStream)
	return c.SendStream(file)
}
