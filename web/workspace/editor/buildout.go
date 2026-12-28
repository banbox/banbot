package editor

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"

	"github.com/banbox/banbot/pkg/childenv"
	"github.com/banbox/banbot/web/workspace/fail"
	workspacetask "github.com/banbox/banbot/web/workspace/task"
)

var buildTargetName = regexp.MustCompile(`^[a-z0-9]+$`)

func badBuild(msg string) error { return &Error{Status: http.StatusBadRequest, Message: msg} }

// BuildEnvs lists the GOOS/GOARCH pairs the Go toolchain can build for.
func BuildEnvs(ctx context.Context) ([]string, error) {
	cmd := exec.CommandContext(ctx, "go", "tool", "dist", "list")
	childenv.Exact(cmd, childenv.Strategy())
	cmd.Env = childenv.Set(cmd.Env, "HOME="+os.TempDir())
	output, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("execute command failed: %w", err)
	}
	return strings.Split(strings.TrimSpace(string(output)), "\n"), nil
}

// buildRoot is the directory a build output must stay in: the data directory for a $ / @ path, else the
// strategy project.
func (p *Project) buildRoot(raw string) (string, error) {
	if strings.HasPrefix(raw, "$") || strings.HasPrefix(raw, "@") {
		return p.dataDir(), nil
	}
	return p.RootDir()
}

// BuildOutput resolves the output file of a build for goos. An empty raw path names the running executable.
func (p *Project) BuildOutput(raw, goos string) (string, error) {
	if raw == "" {
		return os.Executable()
	}
	if goos == "windows" && !strings.HasSuffix(raw, ".exe") {
		raw += ".exe"
	}
	path, err := p.ParsePath(raw)
	if err != nil {
		return "", badBuild("Invalid build output path")
	}
	dir, err := p.buildRoot(raw)
	if err != nil {
		return "", err
	}
	root, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return "", err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil || !workspacetask.PathWithin(parent, root) {
		return "", badBuild("Invalid build output directory")
	}
	path = filepath.Join(parent, filepath.Base(path))
	if info, err := os.Lstat(path); (err == nil && !info.Mode().IsRegular()) || (err != nil && !errors.Is(err, os.ErrNotExist)) {
		return "", badBuild("Invalid build output file")
	}
	return path, nil
}

// BuildArtifactBase is the directory a stored build output must lie in; path is its resolved file.
func (p *Project) BuildArtifactBase(target, path string) (string, error) {
	if target == "" {
		return filepath.Dir(path), nil
	}
	return p.buildRoot(target)
}

// BuildTarget fills the platform defaults of a build request and resolves its output file.
func (p *Project) BuildTarget(goos, goarch, raw string) (targetOS, targetArch, out string, err error) {
	targetOS, targetArch = goos, goarch
	if targetOS == "" {
		targetOS = runtime.GOOS
	}
	if targetArch == "" {
		targetArch = runtime.GOARCH
	}
	if !workspacetask.ValidBuildPlatform(targetOS) || !workspacetask.ValidBuildPlatform(targetArch) {
		return "", "", "", badBuild("Invalid build target platform")
	}
	out, err = p.BuildOutput(raw, targetOS)
	return
}

// ToolBuildPath checks the build request of the strict MCP tool and returns its output path relative to the
// strategy project; an empty path is kept.
func (p *Project) ToolBuildPath(goos, goarch, path string) (string, error) {
	for field, target := range map[string]string{"os": goos, "arch": goarch} {
		if target != "" && !buildTargetName.MatchString(target) {
			return "", fail.Invalid(field, "expected a Go build target name")
		}
	}
	if path == "" {
		return "", nil
	}
	// Validate the final output name that the build service will use.
	if goos == "windows" && !strings.HasSuffix(path, ".exe") {
		path += ".exe"
	}
	rel, err := p.SourcePath(path, false)
	var refused *PathError
	if errors.As(err, &refused) {
		return "", fail.Invalid("path", refused.Reason)
	}
	if err == nil && goos == "windows" && !strings.HasSuffix(rel, ".exe") {
		return "", fail.Invalid("path", "expected a Windows build output ending in .exe")
	}
	return rel, err
}

func (p *Project) sourcePath(path string) (string, error) {
	rel, err := p.SourcePath(path, true)
	var refused *PathError
	if errors.As(err, &refused) {
		return "", fail.Invalid("path", refused.Reason)
	}
	return rel, err
}

// ReadSource reads a Go source file of the strategy project (the strict form of ReadText).
func (p *Project) ReadSource(path string) (Text, error) {
	rel, err := p.sourcePath(path)
	if err != nil {
		return Text{}, err
	}
	return p.ReadText(rel)
}

// SaveSource saves an existing Go source file of the strategy project; goSource tells the file is Go source.
func (p *Project) SaveSource(in Save) (digest string, goSource bool, err error) {
	if in.Path, err = p.sourcePath(in.Path); err != nil {
		return "", false, err
	}
	return p.WriteText(in)
}

// GoSources keeps the Go source nodes of a file tree.
func GoSources(nodes []FileNode) []FileNode {
	return slices.DeleteFunc(nodes, func(node FileNode) bool { return filepath.Ext(node.Path) != ".go" })
}
