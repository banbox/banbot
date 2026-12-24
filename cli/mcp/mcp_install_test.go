package mcp

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

func runMCPCommand(t *testing.T, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	cmd := NewCommand(nil)
	var out, diagnostic bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&diagnostic)
	cmd.SilenceErrors = true
	cmd.SilenceUsage = true
	cmd.SetArgs(args)
	err = cmd.Execute()
	return out.String(), diagnostic.String(), err
}

func TestMCPInstallRoundTrip(t *testing.T) {
	for _, test := range []struct {
		client, name, initial string
	}{
		{"claude-code", ".mcp.json", `{"integer": 9007199254740993, "mcpServers":{"other":{"command":"example","env":{"SECRET":"private-value"}}}}`},
		{"codex", "config.toml", "# Keep this comment\nmodel = 'my-model'\n[mcp_servers.other]\ncommand = 'example' # preserve formatting\n[mcp_servers.other.env]\nSECRET = 'private-value'"},
	} {
		t.Run(test.client, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("CODEX_HOME", dir)
			cfg := filepath.Join(dir, test.name)
			if err := os.WriteFile(cfg, []byte(test.initial), 0600); err != nil {
				t.Fatal(err)
			}
			args := []string{"install", "--client", test.client, "--project-dir", dir, "--datadir", dir, "--binary", filepath.Join(dir, "strategy bot.exe")}
			out, log, err := runMCPCommand(t, args...)
			if err != nil || !strings.Contains(log, "Dry run:") || !strings.Contains(out, "--read-only") || strings.Contains(out+log, "private-value") {
				t.Fatalf("unexpected preview: stdout=%q stderr=%q error=%v", out, log, err)
			}
			assertMCPFile(t, cfg, test.initial)
			apply := append(slices.Clone(args), "--apply")
			_, log, err = runMCPCommand(t, apply...)
			if err != nil {
				t.Fatal(err)
			}
			backup := strings.TrimSpace(strings.Split(log, "Backup: ")[1])
			assertMCPFile(t, backup, test.initial)
			if runtime.GOOS != "windows" {
				info, err := os.Stat(backup)
				if err != nil || info.Mode().Perm()&0077 != 0 {
					t.Fatalf("backup is not private: %v", err)
				}
			}
			_, log, err = runMCPCommand(t, apply...)
			if err != nil || !strings.Contains(log, "No change") {
				t.Fatalf("reinstall is not a no-op: %q %v", log, err)
			}
			uninstall := []string{"install", "--client", test.client, "--project-dir", dir, "--uninstall", "--apply"}
			_, log, err = runMCPCommand(t, uninstall...)
			if err != nil || !strings.Contains(log, "Backup:") {
				t.Fatalf("uninstall failed: %q %v", log, err)
			}
			if test.client == "codex" {
				assertMCPFile(t, cfg, test.initial)
			} else {
				raw, err := os.ReadFile(cfg)
				if err != nil {
					t.Fatal(err)
				}
				var fields map[string]json.RawMessage
				if err := json.Unmarshal(raw, &fields); err != nil || string(fields["integer"]) != "9007199254740993" {
					t.Fatalf("unrelated numeric setting changed: %s", raw)
				}
				var servers map[string]json.RawMessage
				if err := json.Unmarshal(fields["mcpServers"], &servers); err != nil || len(servers) != 1 ||
					!bytes.Contains(servers["other"], []byte("private-value")) {
					t.Fatalf("unrelated server changed: %s", fields["mcpServers"])
				}
			}
			_, log, err = runMCPCommand(t, uninstall...)
			if err != nil || !strings.Contains(log, "No change") {
				t.Fatalf("second uninstall changed config: %q %v", log, err)
			}
		})
	}
}

func TestMCPInstallUnmanagedOrMalformedConfig(t *testing.T) {
	for _, test := range []struct {
		client string
		raw    string
	}{
		{"claude-code", `{"mcpServers":{"banbot":{"command":"custom"}}}`},
		{"claude-code", `{"mcpServers":{},"mcpServers":{},"secret":"do-not-print"}`},
		{"claude-code", `{"mcpServers":{"banbot":{"command":"custom","args":["mcp"],"env":{"BANBOT_MCP_MANAGED":"1","SECRET":"do-not-print"}}}}`},
		{"codex", "[mcp_servers.banbot]\ncommand='custom'\n"},
		{"codex", "[mcp_servers]\nbanbot='do-not-print'\n"},
	} {
		t.Run(test.client+"/"+test.raw[:8], func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("CODEX_HOME", dir)
			target, err := mcpTarget(test.client, dir)
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, target.name)
			if err := os.WriteFile(path, []byte(test.raw), 0600); err != nil {
				t.Fatal(err)
			}
			_, _, err = runMCPCommand(t, "install", "--client", test.client, "--datadir", dir, "--project-dir", dir, "--apply")
			if err == nil || strings.Contains(err.Error(), "do-not-print") {
				t.Fatalf("expected redacted conflict, got %v", err)
			}
			assertMCPFile(t, path, test.raw)
			files, err := os.ReadDir(dir)
			if err != nil || len(files) != 1 {
				t.Fatalf("unexpected file modifications: %v (%v)", files, err)
			}
		})
	}
}

func TestMCPInstallRejectsEscapingSymlinks(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink creation requires Windows developer mode")
	}
	dir := t.TempDir()
	outside := t.TempDir()
	path := filepath.Join(outside, "mcp.json")
	if err := os.WriteFile(path, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", dir)
	if err := os.Symlink(outside, filepath.Join(dir, ".cursor")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(path, filepath.Join(dir, ".mcp.json")); err != nil {
		t.Fatal(err)
	}
	for _, client := range []string{"claude-code", "cursor"} {
		if _, _, err := runMCPCommand(t, "install", "--client", client, "--datadir", dir, "--project-dir", dir, "--apply"); err == nil {
			t.Fatalf("%s followed a symlink outside its configuration root", client)
		}
	}
	assertMCPFile(t, path, "{}")
}

func TestMCPInstallRequiresApply(t *testing.T) {
	root := filepath.Join(t.TempDir(), "new-config")
	t.Setenv("CODEX_HOME", root)
	args := []string{"install", "--client", "codex", "--project-dir", t.TempDir(), "--datadir", t.TempDir(), "--dry-run=false"}
	if _, log, err := runMCPCommand(t, args...); err != nil || !strings.Contains(log, "Dry run:") {
		t.Fatalf("expected preview without --apply: %q, %v", log, err)
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("preview created the config directory: %v", err)
	}
	if _, _, err := runMCPCommand(t, append(slices.Clone(args), "--apply")...); err != nil {
		t.Fatal(err)
	}
	cfg := filepath.Join(root, "config.toml")
	prior, err := os.ReadFile(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, log, err := runMCPCommand(t, "install", "--client", "codex", "--uninstall", "--dry-run=false"); err != nil ||
		!strings.Contains(log, "Dry run:") {
		t.Fatalf("expected uninstall preview without --apply: %q, %v", log, err)
	}
	assertMCPFile(t, cfg, string(prior))
	files, err := os.ReadDir(root)
	if err != nil || len(files) != 1 {
		t.Fatalf("unexpected preview artifacts: %v (%v)", files, err)
	}
}

func TestMCPInstallRejectsUnsafePaths(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, ".mcp.json")
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	args := []string{"install", "--client", "claude-code", "--project-dir", dir, "--datadir", dir}
	for _, flags := range [][]string{nil, {"--apply"}, {"--uninstall", "--apply"}} {
		if _, _, err := runMCPCommand(t, append(slices.Clone(args), flags...)...); err == nil {
			t.Fatalf("accepted a config directory with flags %v", flags)
		}
	}
	cfgDir := t.TempDir()
	t.Setenv("HOME", cfgDir)
	t.Setenv("USERPROFILE", cfgDir)
	if err := os.Mkdir(filepath.Join(cfgDir, "inside"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("inside", filepath.Join(cfgDir, ".cursor")); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	for _, flags := range [][]string{nil, {"--apply"}} {
		if _, _, err := runMCPCommand(t, append([]string{"install", "--client", "cursor", "--datadir", dir}, flags...)...); err == nil {
			t.Fatalf("accepted an in-root config directory symlink with flags %v", flags)
		}
	}
	t.Setenv("CODEX_HOME", filepath.Join(cfgDir, ".cursor"))
	if _, _, err := runMCPCommand(t, "install", "--client", "codex", "--datadir", dir, "--apply"); err == nil {
		t.Fatal("accepted a symlink as CODEX_HOME")
	}
	files, err := os.ReadDir(filepath.Join(cfgDir, "inside"))
	if err != nil || len(files) != 0 {
		t.Fatalf("wrote through directory symlink: %v (%v)", files, err)
	}
}

func TestMCPScaffoldRequiresApply(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"go.mod", "main.go"} {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	args := []string{"scaffold", "--project-dir", dir}
	if _, _, err := runMCPCommand(t, args...); err == nil {
		t.Fatal("scaffold accepted missing --apply")
	}
	for _, name := range []string{"AGENTS.md", ".mcp.json.example"} {
		if _, err := os.Lstat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("scaffold touched %s: %v", name, err)
		}
	}
	if _, _, err := runMCPCommand(t, append(args, "--apply")...); err != nil {
		t.Fatal(err)
	}
}

func TestMCPConfigLiteralArguments(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "path with spaces;touch sentinel.yml")
	out, _, err := runMCPCommand(t, "config", "--client", "claude-desktop", "--project-dir", dir, "--datadir", dir,
		"--config", file, "--allow-research-run")
	if err != nil {
		t.Fatal(err)
	}
	var config struct{ MCPServers map[string]mcpClientEntry }
	if err := json.Unmarshal([]byte(out), &config); err != nil {
		t.Fatal(err)
	}
	entry := config.MCPServers["banbot"]
	want := []string{"mcp", "--project-dir", dir, "--datadir", dir, "--config", file}
	if !slices.Equal(entry.Args, want) || len(entry.Env) != 1 || entry.Env[mcpManagedEnv] != "1" {
		t.Fatalf("config interpolated a path or added credentials: %#v", entry)
	}
	if len(entry.Command) == 0 || !filepath.IsAbs(entry.Command) {
		t.Fatalf("missing absolute executable path: %q", entry.Command)
	}
	for _, value := range []string{"${SECRET}", "line\ninjection"} {
		_, _, err := runMCPCommand(t, "config", "--client", "cursor", "--datadir", dir, "--config", value)
		if err == nil {
			t.Fatalf("unsupported path %q was accepted", value)
		}
	}
	_, _, err = runMCPCommand(t, "config", "--client", "cursor", "--datadir", dir, "--config-data", "secret")
	if err == nil {
		t.Fatal("inline configuration was accepted")
	}
	_, err = os.Stat(filepath.Join(dir, ".mcp.json"))
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("config command modified the project: %v", err)
	}
}

func assertMCPFile(t *testing.T, name, want string) {
	t.Helper()
	raw, err := os.ReadFile(name)
	if err != nil || string(raw) != want {
		t.Fatalf("unexpected contents for %s: %q (%v)", name, raw, err)
	}
}
