package dev

import (
	"context"
	"encoding/json"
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

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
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
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.go"), []byte("package sample\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var server *DevServer
	done := make(chan error, 1)
	go func() {
		done <- runWebWithFactory(&CmdArgs{Host: "127.0.0.1", Port: port, MCP: true, MCPWrite: true, MCPPort: mcpPort, Ctx: ctx},
			func(*CmdArgs) (*DevServer, func(), error) {
				server = newTestDevServer(dir)
				server.Data.Config = config.NewSpecWithDirs(nil, dir, root)
				return server, nil, nil
			})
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
			checkApprovalRequest(t, server, "http://127.0.0.1:"+strconv.Itoa(mcpPort), origin)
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

// An approval names the client that asked and links to the Web UI's own address.
func checkApprovalRequest(t *testing.T, s *DevServer, mcpURL, origin string) {
	t.Helper()
	session := connectDevMCP(t, mcpURL, nil)
	result, err := session.CallTool(t.Context(), &protocol.CallToolParams{Name: "manage_strategy_file",
		Arguments: map[string]any{"op": "delete", "path": "a.go", "idempotency_key": "k"}})
	if err != nil {
		t.Fatal(err)
	}
	items := s.McpWrites.Confirms.List()
	if len(items) != 1 || items[0].Client != "test" || items[0].ClientVerified {
		t.Fatalf("client of the approval: %+v", items)
	}
	raw, _ := json.Marshal(result.StructuredContent)
	if want := `"confirm_url":"` + origin + "/ai#confirm=" + items[0].ID + `"`; !strings.Contains(string(raw), want) {
		t.Fatalf("want %s in %s", want, raw)
	}
}
