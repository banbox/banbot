package dev

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/web/workspace/devapi"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/web/base"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/gofiber/fiber/v2"
)

func TestPublicCommandRequiresExplicitFactory(t *testing.T) {
	command := NewCommand()
	command.SetArgs(nil)
	if err := command.Execute(); err == nil || !strings.Contains(err.Error(), "typed dev server factory is required") {
		t.Fatalf("NewCommand without factory error = %v", err)
	}
}

func TestDevSetupModeMatchesWebSocketRegistration(t *testing.T) {
	for _, setupOnly := range []bool{true, false} {
		app := newDevHTTPApp("")
		server := newTestDevServer(t.TempDir())
		t.Cleanup(server.Stop)
		server.SetupOnly = setupOnly
		server.RegAPI(app.Group("/api/dev"))
		req := httptest.NewRequest(http.MethodGet, "/api/dev/setup/mode", nil)
		req.Host = "localhost"
		res, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		var mode struct {
			SetupOnly *bool `json:"setup_only"`
		}
		err = json.NewDecoder(res.Body).Decode(&mode)
		res.Body.Close()
		if err != nil || res.StatusCode != http.StatusOK || mode.SetupOnly == nil || *mode.SetupOnly != setupOnly {
			t.Fatalf("setup-only=%v: status=%d mode=%+v error=%v", setupOnly, res.StatusCode, mode, err)
		}
		hasWebSocket := false
		for _, route := range app.GetRoutes() {
			if route.Method == http.MethodGet && route.Path == "/api/dev/ws" {
				hasWebSocket = true
			}
		}
		if hasWebSocket == setupOnly {
			t.Fatalf("setup-only=%v: WebSocket registration=%v", setupOnly, hasWebSocket)
		}
	}
}

func TestListenWithContextStopsFiber(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	app := fiber.New()
	done := make(chan error, 1)
	go func() { done <- base.ListenWithContext(ctx, app, "127.0.0.1:0") }()
	t.Cleanup(func() { _ = app.Shutdown() })
	deadline := time.Now().Add(time.Second)
	for len(app.GetRoutes()) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Fiber listener did not stop after runtime context cancellation")
	}
}

func TestValidateWebAuthRequiresPasswordOnPublicBind(t *testing.T) {
	for _, host := range []string{"0.0.0.0", "::", "", "192.0.2.1", "dev.example"} {
		if err := devapi.ValidateWebAuth(host, ""); err == nil {
			t.Errorf("expected password requirement for %q", host)
		}
		if err := devapi.ValidateWebAuth(host, "secret"); err != nil {
			t.Error(err)
		}
	}
	for _, host := range []string{"localhost", "127.0.0.1", "::1", "[::1]"} {
		if err := devapi.ValidateWebAuth(host, ""); err != nil {
			t.Error(err)
		}
	}
}

func TestDevHTTPPasswordlessAuthority(t *testing.T) {
	for _, tc := range []struct {
		host, password string
		want           int
	}{
		{"localhost:8000", "", http.StatusOK},
		{"127.0.0.1:8000", "", http.StatusOK},
		{"[::1]:8000", "", http.StatusOK},
		{"workspace.example", "", http.StatusForbidden},
		{"workspace.example", "secret", http.StatusOK},
	} {
		app := newDevHTTPApp(tc.password)
		empty := NewEmptyServer()
		t.Cleanup(func() { empty.Stop() })
		empty.RegAPI(app.Group("/api/dev"))
		req := httptest.NewRequest(http.MethodGet, "/api/dev/openapi.json", nil)
		req.Host = tc.host
		if tc.password != "" {
			req.SetBasicAuth("banbot", tc.password)
		}
		rsp, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		rsp.Body.Close()
		if rsp.StatusCode != tc.want {
			t.Errorf("%s: got %d, want %d", tc.host, rsp.StatusCode, tc.want)
		}
	}
}

func TestWP12WebBasicAuth(t *testing.T) {
	app := newWebApp()
	app.Use(webBasicAuth("secret"))
	app.Post("/api/kline/csv/upload", func(c *fiber.Ctx) error { return c.SendStatus(http.StatusNoContent) })
	for _, tc := range []struct {
		user, password string
		want           int
	}{
		{"", "", http.StatusUnauthorized},
		{"other", "secret", http.StatusUnauthorized},
		{"banbot", "secreT", http.StatusUnauthorized},
		{"banbot", "secret", http.StatusNoContent},
	} {
		req := httptest.NewRequest(http.MethodPost, "/api/kline/csv/upload", nil)
		if tc.user != "" {
			req.SetBasicAuth(tc.user, tc.password)
		}
		rsp, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		_ = rsp.Body.Close()
		if rsp.StatusCode != tc.want {
			t.Errorf("user %q: status = %d, want %d", tc.user, rsp.StatusCode, tc.want)
		}
		if tc.want == http.StatusUnauthorized {
			challenge := rsp.Header.Get("WWW-Authenticate")
			scheme, realm, _ := strings.Cut(challenge, " ")
			if !strings.EqualFold(scheme, "Basic") || realm != `realm="BanBot WebUI"` {
				t.Errorf("challenge = %q", challenge)
			}
		}
	}
}

func TestMakeNewStratGeneratesCompilableProject(t *testing.T) {
	root := t.TempDir()
	_, sourceFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve test source path")
	}
	banbotRoot := filepath.Clean(filepath.Join(filepath.Dir(sourceFile), "..", ".."))
	banexgRootCmd := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "github.com/banbox/banexg")
	banexgRootCmd.Dir = banbotRoot
	banexgRootBytes, err := banexgRootCmd.Output()
	if err != nil {
		t.Fatalf("resolve banexg module: %v", err)
	}
	banexgRoot := strings.TrimSpace(string(banexgRootBytes))
	goMod := "module example.com/teststrats\n\ngo 1.24.0\n\nreplace github.com/banbox/banbot => " + strconv.Quote(banbotRoot) +
		"\nreplace github.com/banbox/banexg => " + strconv.Quote(banexgRoot) +
		"\n\nrequire github.com/banbox/banbot v0.0.0\n"
	mainGo := "package main\n\nfunc main() {}\n"

	if err := os.WriteFile(filepath.Join(root, "go.mod"), []byte(goMod), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "main.go"), []byte(mainGo), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "scratch"), 0o755); err != nil {
		t.Fatal(err)
	}
	oldWorkDir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(root); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Chdir(oldWorkDir); err != nil {
			t.Errorf("restore working directory: %v", err)
		}
	})
	t.Setenv("BanStratDir", "")

	server := newDevServer(DevDeps{Data: &data.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSpecWithDirs(nil, "", "")},
	}})
	if err := server.Project().NewStrategy("scratch", "Demo", false); err != nil {
		t.Fatal(err)
	}
	generatedTest := `package scratch

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
)

func TestGeneratedStrategyLoadsAndRuns(t *testing.T) {
	strategy := engine.NewState().NewStrategy(&config.RunPolicyConfig{Name: "scratch:Demo"})
	if strategy.OnBar == nil {
		t.Fatal("generated strategy has no OnBar rule")
	}
	strategy.OnBar(&strat.StratJob{})
}
`
	if err := os.WriteFile(filepath.Join(root, "scratch", "generated_test.go"), []byte(generatedTest), 0o644); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command("go", "test", "-mod=mod", "./...")
	cmd.Dir = root
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("generated strategy project does not compile: %v\n%s", err, output)
	}
	generated, err := os.ReadFile(filepath.Join(root, "scratch", "Demo.go"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(generated), "OnBar: func(s *strat.StratJob)") {
		t.Fatalf("generated strategy is missing its executable OnBar rule: %s", generated)
	}
}

func TestWebOpenURLOnlyForLocalDesktop(t *testing.T) {
	cases := []struct {
		name            string
		args            CmdArgs
		docker, desktop bool
		lang, want      string
	}{
		{"default loopback", CmdArgs{Host: "127.0.0.1", Port: 8000, OpenBrowser: true}, false, true, "en-US", "http://127.0.0.1:8000"},
		{"chinese system", CmdArgs{Host: "127.0.0.1", Port: 8000, OpenBrowser: true}, false, true, "zh-CN", "http://127.0.0.1:8000/zh-CN"},
		{"localhost name", CmdArgs{Host: "localhost", Port: 9000, OpenBrowser: true}, false, true, "en-US", "http://localhost:9000"},
		{"ipv6 loopback", CmdArgs{Host: "[::1]", Port: 8000, OpenBrowser: true}, false, true, "en-US", "http://[::1]:8000"},
		{"disabled by flag", CmdArgs{Host: "127.0.0.1", Port: 8000}, false, true, "en-US", ""},
		{"container", CmdArgs{Host: "127.0.0.1", Port: 8000, OpenBrowser: true}, true, true, "en-US", ""},
		{"headless", CmdArgs{Host: "127.0.0.1", Port: 8000, OpenBrowser: true}, false, false, "en-US", ""},
		{"wildcard bind", CmdArgs{Host: "0.0.0.0", Port: 8000, OpenBrowser: true}, false, true, "en-US", ""},
		{"lan address", CmdArgs{Host: "192.168.1.5", Port: 8000, OpenBrowser: true}, false, true, "en-US", ""},
		{"unresolved host name", CmdArgs{Host: "example.internal", Port: 8000, OpenBrowser: true}, false, true, "en-US", ""},
	}
	for _, tc := range cases {
		if got := base.OpenURL(tc.args.OpenBrowser, tc.args.Host, tc.args.Port, tc.docker, tc.desktop, tc.lang); got != tc.want {
			t.Fatalf("%s: open url %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestWebCommandOpensBrowserByDefault(t *testing.T) {
	var got *CmdArgs
	command := NewCommandWithFactory(func(ag *CmdArgs) (*DevServer, func(), error) {
		got = ag
		return nil, nil, fmt.Errorf("stop before listening")
	})
	command.SetArgs([]string{})
	command.SilenceErrors, command.SilenceUsage = true, true
	if err := command.Execute(); err == nil || got == nil || !got.OpenBrowser {
		t.Fatalf("default web command: args=%+v err=%v, want browser opening enabled", got, err)
	}
	command.SetArgs([]string{"--open=false"})
	if err := command.Execute(); err == nil || got.OpenBrowser {
		t.Fatalf("--open=false was ignored: args=%+v err=%v", got, err)
	}
}
