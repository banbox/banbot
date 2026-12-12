package dev

import (
	"context"
	"fmt"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"time"

	"github.com/banbox/banbot/web/workspace/editor"
	"github.com/banbox/banbot/web/workspace/pkg"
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

// fileOpArgs is one editor file operation.
type fileOpArgs = editor.FileOp

// editorError is the editor package's failure; its status stays the HTTP status of the reply.
type editorError = editor.Error

// FileNode is one entry of the strategy project tree.
type FileNode = editor.FileNode

// project is this server's strategy project and data directory; it serializes the project's file operations.
func (s *DevServer) project() *editor.Project {
	s.lazy.mu.Lock()
	defer s.lazy.mu.Unlock()
	if s.lazy.project == nil {
		s.lazy.project = &editor.Project{
			StrategyDir: s.StrategyDir, DataDir: s.DataDir, Expand: s.ParsePath,
			PrivateDirs: []string{"deploy", pkg.DirName},
		}
	}
	return s.lazy.project
}

func (s *DevServer) getRootDir() (string, error)             { return s.project().RootDir() }
func (s *DevServer) parsePath(path string) (string, error)   { return s.project().ParsePath(path) }
func (s *DevServer) strategyTree() ([]FileNode, error)       { return s.project().Tree() }
func (s *DevServer) handleFileOpCore(in editor.FileOp) error { return s.project().FileOp(in) }
func (s *DevServer) makeNewStrat(folder, name string, agentScaffold bool) error {
	return s.project().NewStrategy(folder, name, agentScaffold)
}
func (s *DevServer) editorFileOpPath(root, path string, protectParent bool) (string, error) {
	return s.project().OpPath(root, path, protectParent)
}

// deployPathConflict reports whether path touches the managed deployment directories of dataDir.
func deployPathConflict(path, dataDir string, protectParent bool) bool {
	return editor.PrivateConflict(path, dataDir, protectParent, "deploy", pkg.DirName)
}

func textDigest(content []byte) string { return editor.Digest(content) }

// saveEditorText saves a text file and marks the built binary stale when Go source changed.
func (s *DevServer) saveEditorText(args editorSaveArgs) (string, error) {
	digest, goSource, err := s.project().WriteText(editor.Save{Path: args.Path, Content: args.Content, Digest: args.Digest})
	if goSource {
		s.setDirtyBin()
		s.BroadcastStatus()
	}
	return digest, err
}

// buildStrategy builds the project and returns the task center ID of the build.
func (s *DevServer) buildStrategy(ctx context.Context, args *editorBuildArgs) (int64, error) {
	// 检查是否正在编译
	if !s.beginBuild() {
		return 0, &editorError{Status: 400, Message: "Another build is in progress"}
	}
	s.BroadcastStatus()

	// 在函数结束时确保重置编译状态
	defer func() {
		s.finishBuild()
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
	info := buildTaskInfo{
		BuildSummary: tasks.BuildSummary{OS: targetOS, Arch: targetArch, Name: filepath.Base(outputPath)},
		Target:       args.Path,
	}
	task, err := s.registerBuildTask(ctx, &info)
	if err != nil {
		return 0, err
	}

	// 检测是否为国内网络环境，如果是则设置国内Go代理加速
	conn, err := net.DialTimeout("tcp", "google.com:443", 3*time.Second)
	isChinaNet := err != nil
	if conn != nil {
		conn.Close()
	}

	// 准备编译命令
	cmd := exec.CommandContext(ctx, "go", "build", "-o", outputPath)
	env := append(os.Environ(), fmt.Sprintf("GOARCH=%s", targetArch))
	env = append(env, fmt.Sprintf("GOOS=%s", targetOS))
	if isChinaNet && os.Getenv("GOPROXY") == "" {
		env = append(env, "GO111MODULE=on", "GOPROXY=https://goproxy.cn,direct")
	}
	cmd.Env = env

	// 捕获命令输出
	output, err := cmd.CombinedOutput()
	s.finishBuildTask(task.ID, &info, output, outputPath, err)

	if err != nil {
		s.logger().Warn("Build failed", zap.Error(err), zap.String("output", string(output)))
		return task.ID, &editorError{Status: 500, Message: fmt.Sprintf("Build failed: %v", err)}
	}

	if len(output) > 0 {
		s.logger().Info("Build success", zap.String("output", string(output)))
	} else {
		s.logger().Info("Build completed successfully")
	}

	return task.ID, nil
}
