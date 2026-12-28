package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/pkg/childenv"
	"github.com/banbox/banbot/web/dev"
	"github.com/banbox/banbot/web/mcp"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/spf13/cobra"
)

func newMCPDoctorCommand() *cobra.Command {
	var opts mcpLaunchOptions
	var strategy string
	var timeout time.Duration
	var mcpURL, name, tokenEnv, tokenFile, account, client string
	cmd := &cobra.Command{
		Use: "doctor", Short: "check the strategy binary, research paths, MCP handshake and permissions", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if timeout <= 0 {
				return fmt.Errorf("--timeout must be positive")
			}
			if mcpURL != "" || name != "" {
				return runHTTPDoctorCommand(cmd, mcpURL, name, tokenEnv, tokenFile, account, client, timeout)
			}
			entry, err := opts.launch()
			if err != nil {
				return err
			}
			if err := checkMCPDir(entry.Args[2], "--project-dir"); err != nil {
				return err
			}
			if err := checkMCPDir(entry.Args[4], "--datadir"); err != nil {
				return err
			}
			if _, err := exec.LookPath(entry.Command); err != nil {
				return fmt.Errorf("--binary must point to an executable strategy binary")
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), timeout)
			defer cancel()
			child := exec.CommandContext(ctx, entry.Command, entry.Args...)
			child.Dir = entry.Args[2]
			cleanup, err := childenv.Isolate(child, childenv.Strategy(childenv.ConfigRefs(entry.Args[4], entry.Args...)...))
			if err != nil {
				return err
			}
			defer cleanup()
			client := protocol.NewClient(&protocol.Implementation{Name: "banbot-mcp-doctor", Version: "1"}, nil)
			session, err := client.Connect(ctx, &protocol.CommandTransport{
				Command: child, TerminateDuration: time.Second, MaxLineLength: 4 << 20,
			}, nil)
			// Child logs and tool error messages can contain connection settings.
			if err != nil {
				return fmt.Errorf("MCP handshake failed; check that the strategy binary supports MCP and the research configuration and database are available")
			}
			defer session.Close()
			identity := session.InitializeResult()
			if identity == nil || identity.ServerInfo == nil || !(identity.ServerInfo.Name == "banbot" || strings.HasPrefix(identity.ServerInfo.Name, "banbot-")) || identity.ProtocolVersion == "" {
				return fmt.Errorf("MCP handshake did not identify a Banbot server")
			}
			count, err := checkMCPTools(ctx, session, opts.research)
			if err != nil {
				return err
			}
			if err := checkMCPStrategies(ctx, session, strategy); err != nil {
				return err
			}
			mode := "read-only"
			if opts.research {
				mode = "research run"
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "Strategy binary and research paths OK\nMCP handshake OK (%s)\nTool permissions OK (%s, %d tools)\n",
				identity.ProtocolVersion, mode, count)
			return err
		},
	}
	opts.bind(cmd)
	cmd.Flags().StringVar(&strategy, "strategy", "", "also require a specific registered strategy name")
	cmd.Flags().StringVar(&mcpURL, "url", "", "check a remote Streamable HTTP endpoint instead of the stdio binary")
	cmd.Flags().StringVar(&name, "name", "", "check a saved connection (created by 'bot mcp connect')")
	cmd.Flags().StringVar(&tokenEnv, "token-env", "", "environment variable holding the bearer token")
	cmd.Flags().StringVar(&tokenFile, "token-file", "", "file holding the bearer token")
	cmd.Flags().StringVar(&account, "account", "", "live account sent as X-Account")
	cmd.Flags().StringVar(&client, "client", "", "also check that this client's configuration contains the saved connection (with --name)")
	cmd.Flags().DurationVar(&timeout, "timeout", 20*time.Second, "maximum time for MCP checks")
	return cmd
}

func checkMCPTools(ctx context.Context, session *protocol.ClientSession, research bool) (int, error) {
	tools := make(map[string]bool)
	declared := dev.NewEmptyServer().MCPRegistry()
	for tool, err := range session.Tools(ctx, nil) {
		if err != nil {
			return 0, fmt.Errorf("MCP tools/list failed")
		}
		if !mcpToolReadOnly(declared, tool) && !(research && mcpResearchProfileTool(declared, tool.Name)) {
			return 0, fmt.Errorf("MCP exposes a tool outside the selected permissions")
		}
		tools[tool.Name] = true
	}
	for _, name := range []string{"list_strategies", "get_task", "get_kb"} {
		if !tools[name] {
			return 0, fmt.Errorf("MCP is missing required tool %s", name)
		}
	}
	if research && (!tools["submit_backtest"] || !tools["cancel_task"]) {
		return 0, fmt.Errorf("MCP is missing research submission or cancellation")
	}
	return len(tools), nil
}

// mcpToolReadOnly reports whether a tool cannot change state. Servers declare readOnlyHint per tool; for older
// servers the level of the research tool of that name decides.
func mcpToolReadOnly(research *mcp.Registry, tool *protocol.Tool) bool {
	if tool.Annotations != nil {
		return tool.Annotations.ReadOnlyHint
	}
	declared, ok := research.Lookup(tool.Name)
	return ok && declared.Level == mcp.Read
}

// mcpResearchProfileTool reports whether the research profile may use a tool: every research tool below the edit
// level, that is, reads and the run-level submissions.
func mcpResearchProfileTool(research *mcp.Registry, name string) bool {
	declared, ok := research.Lookup(name)
	return ok && declared.Level <= mcp.Run
}

func checkMCPStrategies(ctx context.Context, session *protocol.ClientSession, wanted string) error {
	result, err := session.CallTool(ctx, &protocol.CallToolParams{Name: "list_strategies"})
	if err != nil || result == nil || result.IsError {
		return fmt.Errorf("MCP cannot read strategy registrations; check the project directory and compiled binary")
	}
	raw, err := json.Marshal(result.StructuredContent)
	var catalog struct {
		Data struct {
			TimeSeries  []string `json:"time_series"`
			Definitions []string `json:"definitions"`
		} `json:"data"`
	}
	if err != nil || json.Unmarshal(raw, &catalog) != nil {
		return fmt.Errorf("MCP returned an invalid strategy catalog")
	}
	names := append(catalog.Data.TimeSeries, catalog.Data.Definitions...)
	if !slices.ContainsFunc(names, func(name string) bool { return strings.TrimSpace(name) != "" }) {
		return fmt.Errorf("no strategies registered; rebuild the binary with the strategy project")
	}
	if wanted != "" && !slices.Contains(names, wanted) {
		return fmt.Errorf("the specified strategy is missing from the compiled binary")
	}
	return nil
}
