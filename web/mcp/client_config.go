package mcp

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/pelletier/go-toml/v2"
)

const ManagedConfigEnv = "BANBOT_MCP_MANAGED"

type StdioConfig struct {
	Command string            `json:"command" toml:"command"`
	Args    []string          `json:"args" toml:"args"`
	Env     map[string]string `json:"env" toml:"env"`
}

func NewStdioConfig(binary, project, data string, research bool, configs []string) StdioConfig {
	args := []string{"mcp", "--project-dir", project, "--datadir", data}
	if !research {
		args = append(args, "--read-only")
	}
	for _, path := range configs {
		args = append(args, "--config", path)
	}
	return StdioConfig{Command: binary, Args: args, Env: map[string]string{ManagedConfigEnv: "1"}}
}

func (cfg StdioConfig) Snippet(client string) ([]byte, error) {
	return clientSnippet(client, "banbot", cfg)
}

func HTTPConfigSnippet(client, url, auth string) ([]byte, error) {
	server := "banbot-research"
	var headers map[string]string
	switch auth {
	case "none":
	case "basic":
		headers = map[string]string{"Authorization": "BANBOT_MCP_AUTHORIZATION"}
	case "account_jwt":
		server = "banbot-live"
		headers = map[string]string{
			"X-Authorization": "BANBOT_MCP_AUTHORIZATION",
			"X-Account":       "BANBOT_MCP_ACCOUNT",
		}
	default:
		return nil, fmt.Errorf("unsupported MCP auth mode %q", auth)
	}
	switch client {
	case "codex":
		entry := map[string]any{"url": url}
		if len(headers) > 0 {
			entry["env_http_headers"] = headers
		}
		return clientSnippet(client, server, entry)
	case "claude-code", "cursor":
		entry := map[string]any{"url": url}
		prefix := "${"
		if client == "claude-code" {
			entry["type"] = "http"
		} else {
			prefix = "${env:"
		}
		for name, key := range headers {
			headers[name] = prefix + key + "}"
		}
		if len(headers) > 0 {
			entry["headers"] = headers
		}
		return clientSnippet(client, server, entry)
	case "vscode", "gemini-cli", "windsurf", "generic":
		// These formats use the same ${env:V}/$V reference style as RemoteEntry.
		entry := RemoteEntry{Name: server, URL: url, TokenEnv: "BANBOT_MCP_AUTHORIZATION"}
		if len(headers) == 0 {
			return clientSnippet(client, server, map[string]any{"url": url})
		}
		built, err := entry.Entry(client)
		if err != nil {
			return nil, err
		}
		// The environment variable holds the complete header value here.
		hdr := map[string]string{}
		for name, key := range headers {
			switch client {
			case "gemini-cli":
				hdr[name] = "$" + key
			default:
				hdr[name] = "${env:" + key + "}"
			}
		}
		built["headers"] = hdr
		return clientSnippet(client, server, built)
	default:
		return nil, fmt.Errorf("unsupported HTTP MCP client %q", client)
	}
}

func clientSnippet(client, server string, entry any) ([]byte, error) {
	servers := map[string]any{server: entry}
	switch client {
	case "codex":
		raw, err := toml.Marshal(map[string]any{"mcp_servers": servers})
		if err != nil {
			return nil, err
		}
		// Avoid redeclaring a parent table already present in the client config.
		return []byte(strings.TrimPrefix(string(raw), "[mcp_servers]\n")), nil
	case "claude-code", "claude-desktop", "cursor", "vscode", "gemini-cli", "windsurf", "generic":
		raw, err := json.MarshalIndent(map[string]any{ServersKey(client): servers}, "", "  ")
		if err != nil {
			return nil, err
		}
		return append(raw, '\n'), nil
	default:
		return nil, fmt.Errorf("unsupported MCP client %q", client)
	}
}
