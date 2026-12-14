package cli

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/spf13/cobra"
)

// envFlagExempt lists the commands that have a --config or --config-data flag but never load a Banbot
// configuration (no ${VAR} reference is read), so they have no use for --no-env-expand.
var envFlagExempt = map[string]string{
	"banbot mcp config":       "--config is a path recorded in the MCP client entry, not loaded",
	"banbot mcp install":      "--config is a path recorded in the MCP client entry, not loaded",
	"banbot mcp doctor":       "--config is a path recorded in the MCP client entry, not loaded",
	"banbot mcp gateway":      "--config is the gateway's own JSON file",
	"banbot mcp gateway pair": "--config is the gateway's own JSON file",
	"banbot research init":    "--config is copied into the frozen run directory unread",
}

// TestEveryConfigCommandOffersNoEnvExpand enumerates the command tree: a command that takes configuration
// (--config or --config-data) must offer --no-env-expand with the shared usage text, so a new command cannot
// read the process environment without a way to refuse it.
func TestEveryConfigCommandOffersNoEnvExpand(t *testing.T) {
	seen := map[string]bool{}
	loaders := 0
	var walk func(c *cobra.Command)
	walk = func(c *cobra.Command) {
		path := c.CommandPath()
		flags := c.LocalFlags()
		takesConfig := flags.Lookup("config") != nil || flags.Lookup("config-data") != nil
		flag := flags.Lookup(config.NoEnvExpandFlag)
		switch reason, exempt := envFlagExempt[path]; {
		case exempt:
			seen[path] = true
			if flag != nil {
				t.Errorf("%s is exempt (%s) but offers --no-env-expand; drop it from envFlagExempt", path, reason)
			}
		case takesConfig && flag == nil:
			t.Errorf("%s takes configuration but has no --%s (bind cmdkit.EnvFlag)", path, config.NoEnvExpandFlag)
		}
		if flag != nil {
			loaders++
			if flag.Usage != config.NoEnvExpandUsage || flag.Value.Type() != "bool" {
				t.Errorf("%s: --%s must be the shared bool flag, got %q", path, config.NoEnvExpandFlag, flag.Usage)
			}
		}
		for _, sub := range c.Commands() {
			walk(sub)
		}
	}
	walk(NewRootCommand())
	if loaders < 40 {
		t.Errorf("only %d commands offer --no-env-expand", loaders)
	}
	for path := range envFlagExempt {
		if !seen[path] {
			t.Errorf("envFlagExempt names %q, which is not a command", path)
		}
	}
}

// TestEnvPolicyIsChosenInOnePlace: no non-test source of the CLI (or the web server's command wiring) picks
// config.EnvExpandAll() itself; every command goes through config.EnvForCommand (cmdkit.EnvFlag), which
// --no-env-expand switches off.
func TestEnvPolicyIsChosenInOnePlace(t *testing.T) {
	for _, dir := range []string{".", "cmdkit", "tool", "opt", "mcp", "research", "live", "data", "kline", "series", "instrument", "tick"} {
		files, _ := filepath.Glob(filepath.Join(dir, "*.go"))
		for _, file := range files {
			if strings.HasSuffix(file, "_test.go") {
				continue
			}
			raw, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := parser.ParseFile(token.NewFileSet(), file, raw, parser.PackageClauseOnly); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(raw), "EnvExpandAll()") {
				t.Errorf("%s calls config.EnvExpandAll(); use cmdkit.EnvFlag so --no-env-expand applies", file)
			}
		}
	}
}
