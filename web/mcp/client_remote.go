package mcp

import (
	"encoding/json"
	"fmt"
	"strings"
)

// RemoteEntry describes one Streamable HTTP MCP server entry in an Agent
// client's configuration. Entry names follow pairing.EntryName
// (banbot-research, banbot-live-<name>, banbot-fleet).
//
// The bearer token is written either as an environment-variable reference
// (TokenEnv, preferred) or, when no variable is available, as a literal value
// that callers must keep in a private (0600) file.
type RemoteEntry struct {
	Name     string
	URL      string
	Token    string // literal bearer token; ignored when TokenEnv is set
	TokenEnv string // environment variable holding the bearer token
	Account  string // sent as X-Account for live robots
}

// Entry renders the client-specific server object. Client formats:
// claude-code {type:http,url,headers}; cursor {url,headers} with ${env:V};
// vscode {type:http,url,headers} under "servers"; gemini-cli {httpUrl,headers};
// windsurf {serverUrl,headers}; codex TOML url/bearer_token_env_var/http_headers;
// claude-desktop has no remote support and uses the mcp-remote bridge.
func (e RemoteEntry) Entry(client string) (map[string]any, error) {
	if e.Name == "" || e.URL == "" {
		return nil, fmt.Errorf("remote MCP entry needs a name and URL")
	}
	if e.Token == "" && e.TokenEnv == "" {
		return nil, fmt.Errorf("remote MCP entry needs a token or token environment variable")
	}
	headers := map[string]string{}
	if e.Account != "" {
		headers["X-Account"] = e.Account
	}
	ref := func(prefix string) string {
		if e.TokenEnv != "" {
			return "Bearer " + prefix
		}
		return "Bearer " + e.Token
	}
	switch client {
	case "claude-code":
		if e.TokenEnv != "" {
			headers["Authorization"] = ref("${" + e.TokenEnv + "}")
		} else {
			headers["Authorization"] = ref("")
		}
		return map[string]any{"type": "http", "url": e.URL, "headers": headers}, nil
	case "cursor", "vscode", "windsurf":
		headers["Authorization"] = ref("${env:" + e.TokenEnv + "}")
		switch client {
		case "cursor":
			return map[string]any{"url": e.URL, "headers": headers}, nil
		case "vscode":
			return map[string]any{"type": "http", "url": e.URL, "headers": headers}, nil
		}
		return map[string]any{"serverUrl": e.URL, "headers": headers}, nil
	case "gemini-cli":
		headers["Authorization"] = ref("$" + e.TokenEnv)
		return map[string]any{"httpUrl": e.URL, "headers": headers}, nil
	case "codex":
		entry := map[string]any{"url": e.URL}
		if e.TokenEnv != "" {
			entry["bearer_token_env_var"] = e.TokenEnv
		} else {
			headers["Authorization"] = "Bearer " + e.Token
		}
		if len(headers) > 0 {
			entry["http_headers"] = headers
		}
		return entry, nil
	case "claude-desktop":
		if e.TokenEnv != "" {
			return nil, fmt.Errorf("claude-desktop cannot reference environment variables; use a literal token")
		}
		args := []string{"-y", "mcp-remote", e.URL, "--header", "Authorization:${BANBOT_MCP_AUTH}"}
		if e.Account != "" {
			args = append(args, "--header", "X-Account:"+e.Account)
		}
		return map[string]any{"command": "npx", "args": args,
			"env": map[string]string{"BANBOT_MCP_AUTH": "Bearer " + e.Token}}, nil
	case "generic":
		headers["Authorization"] = ref("${" + e.TokenEnv + "}")
		return map[string]any{"type": "http", "url": e.URL, "headers": headers}, nil
	}
	return nil, fmt.Errorf("unsupported MCP client %q", client)
}

// Snippet renders a paste-ready configuration fragment for the client.
func (e RemoteEntry) Snippet(client string) ([]byte, error) {
	if client == "generic" && e.TokenEnv == "" {
		// Placeholders: generic snippets must not carry the secret.
		e.Token, e.TokenEnv = "", "BANBOT_MCP_TOKEN"
	}
	entry, err := e.Entry(client)
	if err != nil {
		return nil, err
	}
	return clientSnippet(client, e.Name, entry)
}

// ServersKey is the top-level JSON key that holds server entries.
func ServersKey(client string) string {
	if client == "vscode" {
		return "servers"
	}
	return "mcpServers"
}

// MarshalEntry encodes an entry object for insertion into a client JSON file.
func MarshalEntry(entry map[string]any) (json.RawMessage, error) { return json.Marshal(entry) }

// IsManagedRemoteEntry reports whether raw is a Banbot-style HTTP entry: a
// banbot-* name and a URL ending in the MCP endpoint path. Entries that do not
// match (hand-written stdio servers, other URLs) are never modified.
func IsManagedRemoteEntry(name string, raw json.RawMessage) bool {
	if !strings.HasPrefix(name, "banbot-") && name != "banbot" {
		return false
	}
	var probe map[string]json.RawMessage
	if json.Unmarshal(raw, &probe) != nil {
		return false
	}
	for _, key := range []string{"url", "httpUrl", "serverUrl"} {
		var u string
		if json.Unmarshal(probe[key], &u) == nil && strings.HasSuffix(strings.TrimRight(u, "/"), HTTPPath) {
			return true
		}
	}
	// mcp-remote bridge for Claude Desktop.
	var args []string
	if json.Unmarshal(probe["args"], &args) == nil {
		for i, a := range args {
			if a == "mcp-remote" && i+1 < len(args) && strings.HasSuffix(strings.TrimRight(args[i+1], "/"), HTTPPath) {
				return true
			}
		}
	}
	return false
}
