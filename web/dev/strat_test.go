package dev

import (
	"encoding/json"
	"github.com/banbox/banbot/rtenv"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
)

func scaffoldTestProject(t *testing.T, root string) string {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(root, "scratch"), 0755); err != nil {
		t.Fatal(err)
	}
	for name, contents := range map[string]string{
		"go.mod": "module example.com/strategies\n", "main.go": "package main\n\nfunc main() {}\n",
	} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(contents), 0644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func TestWriteAgentScaffold(t *testing.T) {
	root := scaffoldTestProject(t, filepath.Join(t.TempDir(), "project `example` & $(pwd)"))
	guide := filepath.Join(root, "AGENTS.md")
	example := filepath.Join(root, ".mcp.json.example")
	if err := WriteAgentScaffold(root); err != nil {
		t.Fatal(err)
	}
	guidance, err := os.ReadFile(guide)
	if err != nil || !strings.Contains(string(guidance), "go build -o bot .") ||
		!strings.Contains(string(guidance), "./bot mcp doctor --project-dir . --datadir") || strings.Contains(string(guidance), "$(pwd)") {
		t.Fatalf("unexpected guide: %s (%v)", guidance, err)
	}
	contents, err := os.ReadFile(example)
	if err != nil {
		t.Fatal(err)
	}
	var client struct {
		MCPServers map[string]struct {
			Command string   `json:"command"`
			Args    []string `json:"args"`
		} `json:"mcpServers"`
	}
	if err := json.Unmarshal(contents, &client); err != nil {
		t.Fatal(err)
	}
	server := client.MCPServers["banbot-research"]
	if server.Command != "/path/to/strategy-project/bot" || !slices.Equal(server.Args,
		[]string{"mcp", "--read-only", "--project-dir", "/path/to/strategy-project", "--datadir", "/path/to/research-data"}) {
		t.Fatalf("unexpected MCP example: %s", contents)
	}
	for _, file := range []string{guide, example} {
		if err := os.WriteFile(file, []byte("existing"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	if err := WriteAgentScaffold(root); err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{guide, example} {
		if contents, err := os.ReadFile(file); err != nil || string(contents) != "existing" {
			t.Fatalf("existing file %s changed: %q (%v)", file, contents, err)
		}
	}
}

func TestWriteAgentScaffoldRootAndSymlink(t *testing.T) {
	nonProject := t.TempDir()
	if err := WriteAgentScaffold(nonProject); err == nil {
		t.Fatal("accepted a directory without project markers")
	}
	root := scaffoldTestProject(t, t.TempDir())
	out := filepath.Join(nonProject, "outside.md")
	if err := os.Symlink(out, filepath.Join(root, "AGENTS.md")); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	if err := WriteAgentScaffold(root); err == nil {
		t.Fatal("accepted a symlink as a scaffold file")
	}
	if _, err := os.Lstat(out); !os.IsNotExist(err) {
		t.Fatalf("scaffold followed dangling symlink: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, ".mcp.json.example")); !os.IsNotExist(err) {
		t.Fatalf("scaffold wrote another file after rejecting the symlink: %v", err)
	}
}

func TestNewStratAgentScaffold(t *testing.T) {
	root := scaffoldTestProject(t, t.TempDir())
	s := newDevServer(DevDeps{Data: &data.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSnapshotWithDirs(nil, "", root)},
	}})
	app := newWebApp()
	app.Use(webBasicAuth("test-password"))
	s.RegAPI(app.Group("/api/dev"))
	post := func(body string, auth bool) int {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/api/dev/new_strat", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if auth {
			req.SetBasicAuth("banbot", "test-password")
		}
		rsp, err := app.Test(req)
		if err != nil {
			t.Fatal(err)
		}
		defer rsp.Body.Close()
		return rsp.StatusCode
	}
	const optIn = `{"folder":"scratch/","name":"WithAgent","agent_scaffold":true}`
	if got := post(optIn, false); got != http.StatusUnauthorized {
		t.Fatalf("unauthenticated request: status %d", got)
	}
	if got := post(`{"folder":"scratch/","name":"Legacy"}`, true); got != http.StatusOK {
		t.Fatalf("legacy request: status %d", got)
	}
	for _, file := range []string{"AGENTS.md", ".mcp.json.example", "scratch/WithAgent.go"} {
		if _, err := os.Stat(filepath.Join(root, file)); !os.IsNotExist(err) {
			t.Fatalf("unexpected file %s: %v", file, err)
		}
	}
	if got := post(optIn, true); got != http.StatusOK {
		t.Fatalf("opt-in request: status %d", got)
	}
	for _, file := range []string{"AGENTS.md", ".mcp.json.example", "scratch/WithAgent.go"} {
		if _, err := os.Stat(filepath.Join(root, file)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestNewStratRejectsUnsafeInputs(t *testing.T) {
	root := scaffoldTestProject(t, t.TempDir())
	s := newDevServer(DevDeps{Data: &data.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSnapshotWithDirs(nil, "", root)},
	}})
	outside := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "bad-name"), 0755); err != nil {
		t.Fatal(err)
	}
	for _, input := range [][2]string{
		{"../" + filepath.Base(outside), "Escape"}, {outside, "Escape"},
		{"scratch/../scratch", "Escape"}, {"bad-name", "Demo"}, {"scratch", "Bad\npackage main"},
	} {
		if err := s.makeNewStrat(input[0], input[1], true); err == nil {
			t.Errorf("accepted unsafe input %q", input)
		}
	}
	if err := os.Symlink(outside, filepath.Join(root, "escape")); err == nil {
		if err := s.makeNewStrat("escape", "Escape", true); err == nil {
			t.Fatal("accepted symlink outside the project")
		}
	}
	if _, err := os.Stat(filepath.Join(root, "AGENTS.md")); !os.IsNotExist(err) {
		t.Fatalf("invalid input generated a scaffold: %v", err)
	}
	if files, err := os.ReadDir(outside); err != nil || len(files) != 0 {
		t.Fatalf("invalid input wrote outside project: %v (%v)", files, err)
	}
}
