// Package control is the control plane of a trading runtime: remote commands (web, telegram, cli, mcp, script),
// MCP write approval, the audit log, script pre-authorization, the kill-switch guard and the CLI close tool. It
// depends on biz and the account interfaces only, never on the order managers.
package control
