package editor

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"

	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/workspace/editor"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"go.uber.org/zap"
)

type editorSaveArgs struct {
	Path    string `json:"path" validate:"required"`
	Content string `json:"content" validate:"required"`
	Digest  string `json:"digest"`
}

type editorBuildArgs struct {
	OS   string `json:"os,omitempty"`
	Arch string `json:"arch,omitempty"`
	Path string `json:"path,omitempty"`
}

// editorError is the editor package's failure; its status stays the HTTP status of the reply.
type editorError = editor.Error

// saveEditorText saves a text file and marks the built binary stale when Go source changed.
func (s *Handlers) saveEditorText(args editorSaveArgs) (string, error) {
	digest, goSource, err := s.Project().WriteText(editor.Save{Path: args.Path, Content: args.Content, Digest: args.Digest})
	if goSource {
		s.SetDirtyBin()
		s.BroadcastStatus()
	}
	return digest, err
}

// buildStrategy builds the project and returns the task center ID of the build.
func (s *Handlers) buildStrategy(ctx context.Context, args *editorBuildArgs) (int64, error) {
	// 检查是否正在编译
	if !s.BeginBuild() {
		return 0, &editorError{Status: 400, Message: "Another build is in progress"}
	}
	s.BroadcastStatus()

	// 在函数结束时确保重置编译状态
	defer func() {
		s.FinishBuild()
		s.BroadcastStatus()
	}()

	// 设置目标操作系统和架构
	targetOS := args.OS
	if targetOS == "" {
		targetOS = runtime.GOOS
	}
	targetArch := args.Arch
	if targetArch == "" {
		targetArch = runtime.GOARCH
	}

	if !tasks.ValidBuildPlatform(targetOS) || !tasks.ValidBuildPlatform(targetArch) {
		return 0, &editorError{Status: 400, Message: "Invalid build target platform"}
	}
	outputPath, err := s.buildOutputPath(args.Path, targetOS)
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

	output, err := editor.GoBuild(ctx, outputPath, targetOS, targetArch)
	s.FinishBuildTask(task.ID, &info, output, outputPath, err)

	if err != nil {
		s.Logger().Warn("Build failed", zap.Error(err), zap.String("output", string(output)))
		return task.ID, &editorError{Status: 500, Message: fmt.Sprintf("Build failed: %v", err)}
	}

	if len(output) > 0 {
		s.Logger().Info("Build success", zap.String("output", string(output)))
	} else {
		s.Logger().Info("Build completed successfully")
	}

	return task.ID, nil
}
