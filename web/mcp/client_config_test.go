package mcp

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/pelletier/go-toml/v2"
)

func TestMCPConfigHTTP(t *testing.T) {
	const url = "https://bot.example/prefix/api/mcp"
	for _, mode := range []struct {
		auth, server string
		headers      map[string]string
	}{
		{"none", "banbot-research", nil},
		{"basic", "banbot-research", map[string]string{"Authorization": "BANBOT_MCP_AUTHORIZATION"}},
		{"account_jwt", "banbot-live", map[string]string{
			"X-Authorization": "BANBOT_MCP_AUTHORIZATION", "X-Account": "BANBOT_MCP_ACCOUNT",
		}},
	} {
		for _, client := range []string{"claude-code", "codex", "cursor"} {
			t.Run(mode.auth+"/"+client, func(t *testing.T) {
				snippet, err := HTTPConfigSnippet(client, url, mode.auth)
				if err != nil {
					t.Fatal(err)
				}
				type entry struct {
					URL     string
					Type    string
					Headers map[string]string
					Env     map[string]string `toml:"env_http_headers"`
				}
				var config struct {
					Servers map[string]entry `json:"mcpServers" toml:"mcp_servers"`
				}
				parse := json.Unmarshal
				if client == "codex" {
					parse = toml.Unmarshal
				}
				if err := parse(snippet, &config); err != nil {
					t.Fatalf("invalid %s config: %v", client, err)
				}
				want := entry{URL: url}
				if client == "claude-code" {
					want.Type = "http"
				}
				if client == "codex" {
					want.Env = mode.headers
				} else if mode.headers != nil {
					want.Headers = make(map[string]string)
					for name, key := range mode.headers {
						if client == "cursor" {
							key = "env:" + key
						}
						want.Headers[name] = "${" + key + "}"
					}
				}
				if len(config.Servers) != 1 || !reflect.DeepEqual(config.Servers[mode.server], want) {
					t.Fatalf("got %s, want %+v for %s", snippet, want, mode.server)
				}
			})
		}
	}
}
