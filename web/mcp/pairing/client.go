package pairing

import (
	"regexp"
	"strings"
)

// Client identifiers accepted by `bot mcp connect/install` and the prompt builder.
const (
	ClientClaudeCode    = "claude-code"
	ClientCodex         = "codex"
	ClientCursor        = "cursor"
	ClientClaudeDesktop = "claude-desktop"
	ClientVSCode        = "vscode"
	ClientGeminiCLI     = "gemini-cli"
	ClientWindsurf      = "windsurf"
	ClientGeneric       = "generic"
)

// Clients lists every supported client identifier in display order.
var Clients = []string{ClientClaudeCode, ClientCodex, ClientCursor, ClientClaudeDesktop,
	ClientVSCode, ClientGeminiCLI, ClientWindsurf, ClientGeneric}

// NormalizeClient maps common spellings to a canonical client identifier.
func NormalizeClient(name string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "claude-code", "claude", "claudecode", "claude_code":
		return ClientClaudeCode, true
	case "codex", "codex-cli":
		return ClientCodex, true
	case "cursor":
		return ClientCursor, true
	case "claude-desktop", "claude_desktop":
		return ClientClaudeDesktop, true
	case "vscode", "vs-code", "code", "copilot":
		return ClientVSCode, true
	case "gemini", "gemini-cli":
		return ClientGeminiCLI, true
	case "windsurf":
		return ClientWindsurf, true
	case "generic", "other", "":
		return ClientGeneric, true
	}
	return "", false
}

var nonName = regexp.MustCompile(`[^a-z0-9]+`)

// SafeName lowercases name and reduces it to [a-z0-9-], at most 32 characters.
func SafeName(name string) string {
	s := strings.Trim(nonName.ReplaceAllString(strings.ToLower(name), "-"), "-")
	if len(s) > 32 {
		s = strings.Trim(s[:32], "-")
	}
	return s
}

// EntryName is the fixed client-side server name: banbot-research for the
// research end, banbot-live-<name> for one live robot, banbot-fleet for the
// gateway. Entries named this way are the only ones the installer manages.
func EntryName(role Audience, name string) string {
	switch role {
	case AudienceLive:
		if n := SafeName(name); n != "" {
			return "banbot-live-" + n
		}
		return "banbot-live"
	case AudienceFleet:
		return "banbot-fleet"
	default:
		return "banbot-research"
	}
}

// ManagedName reports whether the entry name follows the Banbot naming rule.
func ManagedName(name string) bool {
	return name == "banbot-research" || name == "banbot-fleet" || name == "banbot-live" ||
		strings.HasPrefix(name, "banbot-live-")
}
