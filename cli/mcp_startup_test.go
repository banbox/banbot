package cli

import (
	"bytes"
	"strings"
	"testing"
)

func TestMCPStartupRejectsMalformedConfiguration(t *testing.T) {
	cmd := NewRootCommand()
	dir := t.TempDir()
	cmd.SetArgs([]string{"mcp", "--datadir", dir, "--config-data", "database: {url: 'postgres://u:hidden-pw@h/db'", "--read-only"})
	cmd.SetIn(strings.NewReader(""))
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SilenceUsage = true
	err := cmd.ExecuteContext(t.Context())
	// the message names the cause, on one line, without the server's directories or a credential
	const prefix = "MCP research configuration is invalid: "
	if err == nil || !strings.HasPrefix(err.Error(), prefix) || !strings.Contains(err.Error(), "invalid YAML") {
		t.Fatalf("MCP startup error = %v", err)
	}
	for _, leak := range []string{dir, "hidden-pw", "\n"} {
		if strings.Contains(err.Error(), leak) {
			t.Fatalf("MCP startup error leaks %q: %v", leak, err)
		}
	}
}
