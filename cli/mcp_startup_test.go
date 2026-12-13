package cli

import (
	"bytes"
	"strings"
	"testing"
)

func TestMCPStartupRejectsMalformedConfiguration(t *testing.T) {
	cmd := NewRootCommand()
	cmd.SetArgs([]string{"mcp", "--datadir", t.TempDir(), "--config-data", "database: {", "--read-only"})
	cmd.SetIn(strings.NewReader(""))
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SilenceUsage = true
	err := cmd.ExecuteContext(t.Context())
	if err == nil || err.Error() != "MCP research configuration is invalid" {
		t.Fatalf("MCP startup error = %v", err)
	}
}
