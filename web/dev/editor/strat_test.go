package editor

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/rtenv"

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

func TestNewStratAgentScaffold(t *testing.T) {
	root := scaffoldTestProject(t, t.TempDir())
	s := newDevServer(testDeps{Data: &data.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSnapshotWithDirs(nil, "", root)},
	}})
	app := newWebApp()
	app.Use(webBasicAuth("test-password"))
	regAPI(s, app.Group("/api/dev"))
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
