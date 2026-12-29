package mcp

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/web/dev"
)

func strategyProject(t *testing.T, dir string) string {
	t.Helper()
	for name, body := range map[string]string{
		"go.mod":  "module example.com/strats\n\nrequire github.com/banbox/banbot v1.0.0\n",
		"main.go": "package main\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func realTempDir(t *testing.T) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

// serveUnset runs the stdio server the way the plugin does when its path options are left empty.
func serveUnset(t *testing.T) (project string, err error) {
	t.Helper()
	cmd := NewCommand(func(args *dev.CmdArgs) (*dev.DevServer, func(), error) {
		project = args.StrategyDir
		return nil, nil, io.EOF // stop before serving
	})
	cmd.SilenceErrors, cmd.SilenceUsage = true, true
	cmd.SetArgs([]string{"--read-only", "--project-dir", "", "--datadir", ""})
	err = cmd.Execute()
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return project, err
}

func TestMCPDetectsUnsetPaths(t *testing.T) {
	t.Setenv("BanStratDir", "")
	data := realTempDir(t)
	config := func() (string, error) {
		out, _, err := runMCPCommand(t, "config", "--client", "cursor")
		return out, err
	}
	t.Run("empty directory", func(t *testing.T) {
		t.Setenv("BanDataDir", data)
		t.Chdir(realTempDir(t))
		for name, run := range map[string]func() (string, error){"config": config, "serve": func() (string, error) { return serveUnset(t) }} {
			_, err := run()
			if err == nil || !strings.Contains(err.Error(), "--project-dir") || !strings.Contains(err.Error(), "BanStratDir") {
				t.Errorf("%s: expected an actionable project error, got %v", name, err)
			}
		}
	})
	t.Run("strategy project", func(t *testing.T) {
		t.Setenv("BanDataDir", data)
		project := strategyProject(t, realTempDir(t))
		t.Chdir(project)
		if got, err := serveUnset(t); err != nil || got != project {
			t.Fatalf("serve detected %q: %v", got, err)
		}
		out, err := config()
		if err != nil || !strings.Contains(out, project) || !strings.Contains(out, data) {
			t.Fatalf("config did not use the detected paths: %v\n%s", err, out)
		}
	})
	t.Run("executable folder", func(t *testing.T) {
		t.Setenv("BanDataDir", data)
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		dir, err := filepath.EvalSymlinks(filepath.Dir(exe))
		if err != nil {
			t.Fatal(err)
		}
		strategyProject(t, dir)
		t.Cleanup(func() {
			_ = os.Remove(filepath.Join(dir, "go.mod"))
			_ = os.Remove(filepath.Join(dir, "main.go"))
		})
		cwd := realTempDir(t)
		t.Chdir(cwd)
		if got, err := serveUnset(t); err != nil || got != dir {
			t.Fatalf("serve detected %q: %v", got, err)
		}
		// Claude Code's project file is never written into a folder the user did not name.
		if _, _, err := runMCPCommand(t, "install", "--client", "claude-code", "--apply"); err == nil ||
			!strings.Contains(err.Error(), "--project-dir") {
			t.Fatalf("install wrote for an unnamed folder: %v", err)
		}
		if _, err := os.Stat(filepath.Join(cwd, ".mcp.json")); !os.IsNotExist(err) {
			t.Fatalf("unexpected .mcp.json: %v", err)
		}
	})
	t.Run("no data directory", func(t *testing.T) {
		t.Chdir(strategyProject(t, realTempDir(t)))
		for _, value := range []string{"", filepath.Join(data, "missing")} {
			t.Setenv("BanDataDir", value)
			if _, err := config(); err == nil || !strings.Contains(err.Error(), "--datadir") {
				t.Errorf("BanDataDir=%q: expected an actionable data error, got %v", value, err)
			}
		}
		t.Setenv("BanDataDir", "")
		if _, err := serveUnset(t); err == nil || !strings.Contains(err.Error(), "--datadir") {
			t.Errorf("serve: expected an actionable data error, got %v", err)
		}
	})
}

func TestMCPInstallWithSkills(t *testing.T) {
	project := strategyProject(t, realTempDir(t))
	t.Setenv("BanStratDir", "")
	t.Chdir(project)
	args := []string{"install", "--client", "claude-code", "--datadir", realTempDir(t), "--skills"}
	skill := filepath.Join(project, ".claude", "skills", "banbot-onboarding", "SKILL.md")
	if _, log, err := runMCPCommand(t, args...); err != nil || !strings.Contains(log, "would install the Banbot skills") {
		t.Fatalf("preview: %q %v", log, err)
	}
	if _, err := os.Stat(skill); !os.IsNotExist(err) {
		t.Fatalf("preview wrote skills: %v", err)
	}
	if _, _, err := runMCPCommand(t, append(args, "--apply")...); err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{skill, filepath.Join(project, ".mcp.json")} {
		if _, err := os.Stat(file); err != nil {
			t.Fatalf("install did not write %s: %v", file, err)
		}
	}
	if _, _, err := runMCPCommand(t, append(args, "--apply", "--uninstall")...); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(skill); !os.IsNotExist(err) {
		t.Fatalf("uninstall kept skills: %v", err)
	}
	if _, _, err := runMCPCommand(t, "install", "--client", "cursor", "--skills"); err == nil {
		t.Fatal("--skills accepted a client without a skills directory")
	}
}
