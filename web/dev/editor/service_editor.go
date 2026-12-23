// Package editor serves the developer Web source editor, strategy builds and script runs.
package editor

import (
	"context"
	"path/filepath"
	"sync"

	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/dev/data"
	"github.com/banbox/banbot/web/scriptmcp"
	"github.com/banbox/banbot/web/workspace/editor"
	"github.com/banbox/banbot/web/workspace/scriptrun"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"go.uber.org/zap"
)

// Handlers serves the editor domain over the shared core.
type Handlers struct {
	*common.Core
	data       *data.Handlers
	scriptRuns *scriptrun.Runner
	lazy       struct {
		mu     sync.Mutex
		script *scriptmcp.Env
	}
}

// New binds the editor domain; the script runner is created over the shared admission and task insertion.
func New(c *common.Core, d *data.Handlers) *Handlers {
	h := &Handlers{Core: c, data: d}
	h.scriptRuns = h.newScriptRunner()
	return h
}

// editorError is the editor package's failure; its status stays the HTTP status of the reply.
type editorError = editor.Error

// saveEditorText saves a text file and marks the built binary stale when Go source changed.
func (s *Handlers) saveEditorText(args editor.Save, write func(editor.Save) (string, bool, error)) (string, error) {
	digest, goSource, err := write(args)
	if goSource {
		s.SetDirtyBin()
		s.BroadcastStatus()
	}
	return digest, err
}

// buildStrategy builds the project and returns the task center ID of the build.
func (s *Handlers) buildStrategy(ctx context.Context, args *editor.BuildIn) (int64, error) {
	if !s.BeginBuild() {
		return 0, &editorError{Status: 400, Message: "Another build is in progress"}
	}
	s.BroadcastStatus()
	defer func() {
		s.FinishBuild()
		s.BroadcastStatus()
	}()
	targetOS, targetArch, outputPath, err := s.Project().BuildTarget(args.OS, args.Arch, args.Path)
	if err != nil {
		return 0, err
	}
	// BanStratDir may differ from the working directory of the server
	projectDir, err := s.Project().RootDir()
	if err != nil {
		return 0, err
	}
	info := common.BuildTaskInfo{
		BuildSummary: tasks.BuildSummary{OS: targetOS, Arch: targetArch, Name: filepath.Base(outputPath)},
		Target:       args.Path,
	}
	task, err := s.RegisterBuildTask(ctx, &info)
	if err != nil {
		return 0, err
	}
	output, err := editor.GoBuild(ctx, projectDir, outputPath, targetOS, targetArch)
	s.FinishBuildTask(task.ID, &info, output, outputPath, err)
	if err != nil {
		s.Logger().Warn("Build failed", zap.Error(err), zap.String("output", string(output)))
		return task.ID, &editorError{Status: 500, Message: "Build failed: " + err.Error()}
	}
	s.Logger().Info("Build success", zap.String("output", string(output)))
	return task.ID, nil
}
