package live

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/agent"
	"github.com/banbox/banbot/web/live/common"
)

func TestLiveAgentSettingsAndModelTest(t *testing.T) {
	for _, tc := range []struct {
		maxLevel, user, level string
	}{
		{"", "trader", ""},
		{"trade", "reader", "read"},
		{"trade", "operator", "operate"},
		{"operate", "trader", "operate"},
		{"trade", "trader", "trade"},
	} {
		t.Run(tc.maxLevel+"/"+tc.user, func(t *testing.T) {
			enabled := tc.maxLevel != ""
			app, h := liveMCPTestApp(t, config.LiveMCPConfig{Enable: enabled, Level: tc.maxLevel})
			h.Deps.DefaultAccount = "acc"
			token := liveMCPToken(t, tc.user)
			for _, check := range []struct {
				method, route, account, jwt, body string
				status                            int
			}{
				{"GET", "settings", "acc", token, "", 200},
				{"GET", "settings", "acc", "", "", 401},
				{"GET", "settings", "", token, "", 400},
				{"GET", "settings", "foreign", token, "", 403},
				{"GET", "settings", "blocked", token, "", 403},
				{"GET", "settings?account=foreign", "acc", token, "", 400},
				{"POST", "model_test", "acc", token, "", 200},
				{"POST", "model_test", "acc", "", "", 401},
				{"POST", "model_test", "acc", "invalid", "", 401},
				{"POST", "model_test", "foreign", token, "", 403},
				{"POST", "model_test", "blocked", token, "", 403},
				{"POST", "model_test?url=https://foreign.invalid", "acc", token, "", 400},
				{"POST", "model_test", "acc", token, `{"path":"../../private","cmd":"whoami"}`, 400},
			} {
				req := httptest.NewRequest(check.method, "/api/bot/agent/"+check.route, strings.NewReader(check.body))
				req.Host = "spoofed.invalid"
				req.Header.Set("X-Account", check.account)
				if check.jwt != "" {
					req.Header.Set("X-Authorization", "Bearer "+check.jwt)
				}
				resp, err := app.Test(req, -1)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				if resp.StatusCode != check.status {
					t.Fatalf("%s %s for account %q: got %d, want %d", check.method, check.route, check.account, resp.StatusCode, check.status)
				}
				if check.status != http.StatusOK {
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
					Account  string
					Level    string
					Tools    []struct{ Name, Level string }
					MCP      agent.MCPSettings
					Snippets struct {
						Stdio, HTTP map[string]string
					} `json:"mcp_snippets"`
				}
				if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
					t.Fatal(err)
				}
				wantEndpoint := agent.MCPSettings{Auth: "none"}
				if enabled {
					wantEndpoint = agent.MCPSettings{Enabled: true, URL: "/api/mcp", Auth: "account_jwt"}
				}
				if result.Account != "acc" || result.Level != tc.level || result.MCP != wantEndpoint ||
					result.Tools == nil || (len(result.Tools) > 0) != enabled {
					t.Fatalf("settings = %+v", result)
				}
				if len(result.Snippets.Stdio) != 0 || enabled != (len(result.Snippets.HTTP) != 0) {
					t.Fatalf("unexpected transports: %+v", result.Snippets)
				}
				if enabled {
					for _, client := range []string{"claude-code", "codex", "cursor"} {
						snippet := result.Snippets.HTTP[client]
						marker := `"/api/mcp"`
						if client == "codex" {
							marker = "'/api/mcp'"
						}
						if !strings.Contains(snippet, marker) ||
							!strings.Contains(snippet, "BANBOT_MCP_AUTHORIZATION") ||
							!strings.Contains(snippet, "BANBOT_MCP_ACCOUNT") ||
							strings.Contains(snippet, token) || strings.Contains(snippet, req.Host) {
							t.Fatalf("%s live snippet = %q", client, snippet)
						}
					}
				}
				visible := map[string]string{}
				for _, tool := range result.Tools {
					if common.LiveMCPLevel(tool.Level) > common.LiveMCPLevel(tc.level) {
						t.Fatalf("tool exceeds %q: %+v", tc.level, tool)
					}
					visible[tool.Name] = tool.Level
				}
				if (visible["get_balance"] == "read") != enabled ||
					(visible["close_order"] == "operate") != (tc.level == "operate" || tc.level == "trade") ||
					(visible["force_enter"] == "trade") != (tc.level == "trade") {
					t.Fatalf("unexpected tool access: %+v", visible)
				}
			}
		})
	}
}
