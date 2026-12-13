package dev

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/banbox/banbot/web/agent"
	"github.com/banbox/banbot/web/mcp"
)

func TestDevAgentSettingsAndModelTest(t *testing.T) {
	const base = "/api/dev/agent/"
	for _, tc := range []struct {
		name         string
		enabled      bool
		basic, write bool
		level        string
		auth         string
	}{
		{name: "http_disabled", level: "operate", auth: "none"},
		{name: "run", level: "operate", auth: "none", enabled: true},
		{name: "edit", level: "trade", auth: "basic", enabled: true, basic: true, write: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newDevServer(DevDeps{})
			t.Cleanup(func() { s.Stop() })
			s.AgentWrite, s.WebBasic = tc.write, tc.basic
			if tc.enabled {
				listener, err := net.Listen("tcp4", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				port := listener.Addr().(*net.TCPAddr).Port
				_ = listener.Close()
				args := &CmdArgs{MCPPort: port, MCPWrite: tc.write}
				if tc.basic {
					args.Password = "private-password"
				}
				stop, err := s.listenMCP(args)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(stop)
				if want := fmt.Sprintf("http://127.0.0.1:%d/api/mcp", port); s.McpURL != want {
					t.Fatalf("MCP URL = %q, want %q", s.McpURL, want)
				}
			}
			app := newWebApp()
			if tc.basic {
				app.Use(webBasicAuth("private-password"))
			}
			s.regAgentAPI(app.Group("/api/dev"))
			for _, check := range []struct {
				method, target, origin, site, body string
				code                               int
			}{
				{"GET", base + "settings", "", "", "", 200},
				{"POST", base + "model_test", "http://127.0.0.1:8000", "same-origin", "", 200},
				{"POST", base + "model_test", "https://foreign.invalid", "", "", 403},
				{"POST", base + "model_test", "null", "", "", 403},
				{"POST", base + "model_test", "", "cross-site", "", 403},
				{"POST", base + "model_test?path=../../private", "", "", "", 400},
				{"POST", base + "model_test", "", "", `{"cmd":"whoami","url":"https://foreign.invalid"}`, 400},
				{"GET", base + "settings?account=other", "", "", "", 400},
			} {
				req := httptest.NewRequest(check.method, check.target, strings.NewReader(check.body))
				req.Host = "127.0.0.1:8000"
				req.Header.Set("Origin", check.origin)
				req.Header.Set("Sec-Fetch-Site", check.site)
				if tc.basic {
					req.SetBasicAuth("banbot", "private-password")
				}
				resp, err := app.Test(req, -1)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				if resp.StatusCode != check.code {
					t.Fatalf("%s %s (%s/%s): got %d, want %d", check.method, check.target, check.origin, check.site, resp.StatusCode, check.code)
				}
				if check.code != 200 {
					continue
				}
				if check.method == "POST" {
					var result struct {
						OK     bool
						Reason string
					}
					if err := json.NewDecoder(resp.Body).Decode(&result); err != nil || result.OK || result.Reason != "model_unconfigured" {
						t.Fatalf("model test: %+v, %v", result, err)
					}
					continue
				}
				var result struct {
					Configured bool `json:"model_configured"`
					Share      bool `json:"share_trading_data"`
					Account    string
					Level      string
					Tools      []struct{ Name, Level string }
					MCP        agent.MCPSettings
					Snippets   struct {
						Stdio, HTTP map[string]string
					} `json:"mcp_snippets"`
				}
				if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
					t.Fatal(err)
				}
				if result.Configured || result.Share || result.Account != "" || result.Level != tc.level ||
					result.MCP.Auth != tc.auth || result.MCP.URL != s.McpURL || result.MCP.Enabled != tc.enabled ||
					len(result.Tools) == 0 {
					t.Fatalf("settings = %+v", result)
				}
				for _, client := range []string{"claude-code", "codex", "cursor"} {
					stdio := mcp.NewStdioConfig("/path/to/banbot", "/path/to/project", "/path/to/data", false, nil)
					want, err := stdio.Snippet(client)
					if err != nil || result.Snippets.Stdio[client] != string(want) {
						t.Fatalf("%s stdio snippet = %q, want %q (%v)", client, result.Snippets.Stdio[client], want, err)
					}
					if tc.enabled {
						want, err = mcp.HTTPConfigSnippet(client, s.McpURL, tc.auth)
						if err != nil || result.Snippets.HTTP[client] != string(want) {
							t.Fatalf("%s HTTP snippet = %q, want %q (%v)", client, result.Snippets.HTTP[client], want, err)
						}
					} else if len(result.Snippets.HTTP) != 0 {
						t.Fatalf("disabled HTTP returned snippets: %v", result.Snippets.HTTP)
					}
				}
				var hasRun, hasEdit bool
				for _, tool := range result.Tools {
					hasRun = hasRun || (tool.Name == "submit_backtest" && tool.Level == "operate")
					hasEdit = hasEdit || (tool.Name == "build" && tool.Level == "trade")
				}
				if !hasRun || hasEdit != tc.write {
					t.Fatalf("unexpected tools: %+v", result.Tools)
				}
			}
			host, want := "foreign.invalid", http.StatusForbidden
			if tc.basic {
				host, want = "127.0.0.1:8000", http.StatusUnauthorized
			}
			req := httptest.NewRequest("POST", base+"model_test", nil)
			req.Host = host
			resp, err := app.Test(req, -1)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != want {
				t.Fatalf("unauthorized request: got %d, want %d", resp.StatusCode, want)
			}
		})
	}
}
