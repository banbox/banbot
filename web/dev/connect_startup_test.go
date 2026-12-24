package dev

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
)

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// The routes are registered before the MCP listener is up, as `bot web` does.
func TestResearchConnectRoutesRegisteredBeforeMCPListener(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(func() { s.Stop() })
	app := newWebApp()
	s.deploy.RegConnectAPI(app.Group("/api/dev"))
	stop, err := s.listenMCP(&CmdArgs{MCPPort: freePort(t)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	for _, tc := range []struct{ method, path, body string }{
		{"POST", "/api/dev/connect/code", `{"level":"read","client":"codex"}`},
		{"GET", "/api/dev/connect/tokens", ""},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		req.Header.Set("Content-Type", "application/json")
		req.Host = "127.0.0.1:8000"
		res, err := app.Test(req, 120000)
		if err != nil {
			t.Fatal(err)
		}
		var out strings.Builder
		_, _ = io.Copy(&out, res.Body)
		res.Body.Close()
		if res.StatusCode != http.StatusOK || !strings.Contains(out.String(), s.McpURL) {
			t.Fatalf("%s %s: %d %s", tc.method, tc.path, res.StatusCode, out.String())
		}
	}
}

// The whole `bot web` start-up: pairing works against the running server.
func TestWebStartupIssuesPairingCode(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	dir := t.TempDir()
	port, mcpPort := freePort(t), freePort(t)
	// Current UI assets, so start-up downloads nothing.
	uidist := filepath.Join(dir, "uidist")
	if err := os.MkdirAll(uidist, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{"index.html": "ok", "version.txt": core.UIVersion} {
		if err := os.WriteFile(filepath.Join(uidist, name), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	done := make(chan error, 1)
	go func() {
		done <- runWebWithFactory(&CmdArgs{Host: "127.0.0.1", Port: port, MCP: true, MCPPort: mcpPort, Ctx: ctx},
			func(*CmdArgs) (*DevServer, func(), error) { return newTestDevServer(dir), nil, nil })
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			t.Error("web server did not stop")
		}
	})
	origin := "http://127.0.0.1:" + strconv.Itoa(port)
	deadline := time.Now().Add(60 * time.Second)
	for {
		req, _ := http.NewRequest("POST", origin+"/api/dev/connect/code", strings.NewReader(`{"level":"read"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Origin", origin)
		res, err := http.DefaultClient.Do(req)
		if err == nil {
			var out strings.Builder
			_, _ = io.Copy(&out, res.Body)
			res.Body.Close()
			if res.StatusCode != http.StatusOK {
				t.Fatalf("code: %d %s", res.StatusCode, out.String())
			}
			return
		}
		select {
		case err := <-done:
			done <- err
			t.Fatalf("web server stopped: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("web server did not start: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
