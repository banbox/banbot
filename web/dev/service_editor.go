package dev

import (
	"context"
	"errors"
	"fmt"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/utils"
	"go.uber.org/zap"
)

const localEditorConfig = "$/config.local.yml"
const missingConfigDigest = "missing"

type editorError struct {
	status  int
	message string
}

func (e *editorError) Error() string { return e.message }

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

func (s *DevServer) readEditorText(name string) (map[string]any, error) {
	path, err := s.parsePath(name)
	if err != nil {
		return nil, err
	}

	content, err2 := utils.ReadTextFile(path)
	if err2 != nil {
		if name == localEditorConfig && errors.Is(err2, os.ErrNotExist) {
			return map[string]any{"data": "", "digest": missingConfigDigest}, nil
		}
		return nil, err2
	}

	return map[string]any{
		"data":   content,
		"digest": textDigest([]byte(content)),
	}, nil
}

func (s *DevServer) writeEditorText(args *editorSaveArgs) (map[string]any, error) {
	if args.Digest == "" {
		return nil, &editorError{http.StatusPreconditionRequired, "Read the file before saving; its original digest is required"}
	}

	// 检查内容是否为空
	if len(strings.TrimSpace(args.Content)) == 0 {
		return nil, &editorError{400, "Content cannot be empty"}
	}

	path, err := s.parsePath(args.Path)
	if err != nil {
		return nil, err
	}

	// Compare the browser's version first, then pass the exact bytes to the
	// canonical-path writer, which rechecks them under the shared write lock.
	expected, err := os.ReadFile(path)
	create := args.Path == localEditorConfig && args.Digest == missingConfigDigest
	if err != nil {
		if !os.IsNotExist(err) {
			return nil, err
		}
		if !create {
			return nil, &editorError{http.StatusBadRequest, "File not found"}
		}
	} else if create || textDigest(expected) != args.Digest {
		return nil, &editorError{http.StatusConflict, "The file changed since it was read; reload it before saving"}
	}
	if writeErr := config.WriteConfigAtomic(path, expected, []byte(args.Content)); writeErr != nil {
		if strings.Contains(writeErr.Error(), "conflict") {
			return nil, &editorError{http.StatusConflict, "The file changed while saving; reload it before saving"}
		}
		return nil, writeErr
	}
	if strings.HasSuffix(path, ".go") {
		s.setDirtyBin()
		s.BroadcastStatus()
	}

	return map[string]any{
		"code":   200,
		"digest": textDigest([]byte(args.Content)),
	}, nil
}

func (s *DevServer) buildStrategy(ctx context.Context, args *editorBuildArgs) (map[string]any, error) {
	// 检查是否正在编译
	if !s.beginBuild() {
		return nil, &editorError{400, "Another build is in progress"}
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
		return nil, &editorError{400, "Invalid build target platform"}
	}
	outputPath, err := s.buildOutputPath(args.Path, targetOS)
	if err != nil {
		return nil, err
	}
	info := buildTaskInfo{
		BuildSummary: tasks.BuildSummary{OS: targetOS, Arch: targetArch, Name: filepath.Base(outputPath)},
		Target:       args.Path,
	}
	task, err := s.registerBuildTask(ctx, &info)
	if err != nil {
		return nil, err
	}
	result := map[string]any{"code": 200, "task_id": task.ID}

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
		return result, &editorError{500, fmt.Sprintf("Build failed: %v", err)}
	}

	if len(output) > 0 {
		s.logger().Info("Build success", zap.String("output", string(output)))
	} else {
		s.logger().Info("Build completed successfully")
	}

	return result, nil
}
