package dev

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
)

// Offline and without UI assets `bot web` still serves the API and MCP, and UI pages say how to install them.
func TestWebServesMCPWithoutUIAssets(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	dir := t.TempDir()
	port, mcpPort := freePort(t), freePort(t)
	var server *DevServer
	done := make(chan error, 1)
	go func() {
		done <- runWebWithFactory(&CmdArgs{Host: "127.0.0.1", Port: port, MCP: true, MCPPort: mcpPort, Ctx: ctx},
			func(*CmdArgs) (*DevServer, func(), error) {
				server = newTestDevServer(dir)
				server.Data.Config = config.NewSpecWithDirs(nil, dir, t.TempDir())
				server.Data.Core = core.NewStateWith(core.WithNetDisable(true))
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
	get := func(url string) (int, string, error) {
		res, err := http.Get(url)
		if err != nil {
			return 0, "", err
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		return res.StatusCode, string(body), err
	}
	origin := "http://127.0.0.1:" + strconv.Itoa(port)
	var status int
	var body string
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		var err error
		if status, body, err = get(origin + "/"); err == nil {
			break
		}
		select {
		case err := <-done:
			done <- err
			t.Fatalf("web server stopped: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
	if status != http.StatusServiceUnavailable || !strings.Contains(body, "bot tool install-ui") {
		t.Fatalf("UI page: %d %s", status, body)
	}
	if status, body, err := get(origin + "/api/ping"); err != nil || status != 200 || !strings.Contains(body, strconv.Itoa(mcpPort)) {
		t.Fatalf("ping: %d %s %v", status, body, err)
	}
	if status, _, err := get(origin + "/api/nothing"); err != nil || status != http.StatusNotFound {
		t.Fatalf("unknown API path: %d %v", status, err)
	}
	if status, _, err := get("http://127.0.0.1:" + strconv.Itoa(mcpPort) + "/mcp"); err != nil || status == 0 {
		t.Fatalf("MCP endpoint: %d %v", status, err)
	}
}
