package research

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	bresearch "github.com/banbox/banbot/research"
	"github.com/banbox/banbot/web/workspace/fail"
)

// Space decides which research run directories the server may open: those below the configured research
// root and the run whose workspace the server itself serves.
type Space struct {
	// Root is the configured research root as a real path; empty when none is configured.
	Root string
	// Project returns the strategy project directory the server edits.
	Project func() (string, error)
	// DataDir returns the data directory of the server.
	DataDir func() string
}

// ResolveRoot checks that root is an existing directory and returns its real path; an empty root stays empty.
func ResolveRoot(root string) (string, error) {
	if root == "" {
		return "", nil
	}
	absolute, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	real, err := filepath.EvalSymlinks(absolute)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(real)
	if err != nil || !info.IsDir() {
		return "", fmt.Errorf("research root must be a directory")
	}
	return real, nil
}

// RunPath resolves a run directory the caller named. A new run (create) must not exist yet; its parent is
// resolved through symbolic links. Anything outside the allowed places is refused.
func (w Space) RunPath(dir string, create bool) (string, error) {
	denied := fail.Invalid("run_dir", "run must be the strategy project's parent or inside the configured research root")
	if dir == "" || HasParentComponent(dir) {
		return "", denied
	}
	absolute, err := filepath.Abs(dir)
	if err != nil {
		return "", denied
	}
	var real string
	if create {
		parent, err := filepath.EvalSymlinks(filepath.Dir(absolute))
		if err != nil {
			return "", denied
		}
		real = filepath.Join(parent, filepath.Base(absolute))
		if _, err := os.Lstat(real); !os.IsNotExist(err) {
			return "", denied
		}
	} else {
		real, err = filepath.EvalSymlinks(absolute)
		if err != nil {
			return "", denied
		}
	}
	if w.Root != "" && real != w.Root && within(real, w.Root) {
		return real, nil
	}
	project, err := w.Project()
	if err == nil {
		project, err = filepath.EvalSymlinks(project)
	}
	if err == nil && filepath.Base(project) == "workspace" && real == filepath.Dir(project) {
		return real, nil
	}
	return "", denied
}

// CheckWorkspace requires that the server serves the workspace and workspace/data of the run in dir.
func (w Space) CheckWorkspace(dir string) error {
	project, err := w.Project()
	if err == nil {
		project, err = filepath.EvalSymlinks(project)
	}
	data, dataErr := filepath.EvalSymlinks(w.DataDir())
	if err != nil || dataErr != nil || project != filepath.Join(dir, "workspace") || data != filepath.Join(project, "data") {
		return fail.Invalid("run_dir", "connect MCP to this run's workspace and workspace/data")
	}
	return nil
}

// WithRun opens the run in dir (resolved by RunPath) for f and closes it afterwards. A failure of f that is
// not already a fail.Error is reported as a failed research step.
func WithRun[T any](w Space, dir string, f func(run *bresearch.Run, dir string) (T, error)) (T, error) {
	var zero T
	path, err := w.RunPath(dir, false)
	if err != nil {
		return zero, err
	}
	run, err := bresearch.OpenRun(path)
	if err != nil {
		return zero, fail.Failed("research", "run_dir", fail.Bounded(err.Error()))
	}
	defer run.Close()
	out, err := f(run, path)
	if err != nil {
		if _, ok := err.(*fail.Error); ok {
			return zero, err
		}
		return zero, fail.Failed("research", "run_dir", fail.Bounded(err.Error()))
	}
	return out, nil
}

// SelectProtocol picks the protocol of a new or replaced run: a full protocol, or a named preset.
func SelectProtocol(preset string, p *bresearch.Protocol) (*bresearch.Protocol, error) {
	if p != nil {
		if preset != "" {
			return nil, fail.Invalid("protocol", "provide either a preset or a full protocol")
		}
		return p, nil
	}
	resolved, err := bresearch.Preset(preset)
	if err != nil {
		return nil, fail.Invalid("preset", err.Error())
	}
	return &resolved, nil
}

// InitRun freezes the source, local config and market snapshot in a new run directory and returns the
// run and workspace paths.
func (w Space) InitRun(dir, sourceName, source, config string, markets any, protocol *bresearch.Protocol) (map[string]string, error) {
	path, err := w.RunPath(dir, true)
	if err != nil {
		return nil, err
	}
	snapshot, err := json.Marshal(markets)
	if err != nil {
		return nil, fail.Invalid("markets", "invalid market snapshot")
	}
	if err := bresearch.InitContents(bresearch.InitOptions{Dir: path, Protocol: protocol}, sourceName,
		[]byte(source), []byte(config), snapshot); err != nil {
		return nil, fail.Failed("research", "run_dir", fail.Bounded(err.Error()))
	}
	return map[string]string{"run_dir": path, "workspace": filepath.Join(path, "workspace")}, nil
}
