package entry

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/workspace/editor"
	"github.com/spf13/cobra"
)

const mcpManagedEnv = mcp.ManagedConfigEnv

type mcpLaunchOptions struct {
	binary, project, data string
	configs               []string
	research              bool
}

type mcpClientEntry = mcp.StdioConfig

func (opts *mcpLaunchOptions) bind(cmd *cobra.Command) {
	flags := cmd.Flags()
	flags.StringVar(&opts.binary, "binary", "", "compiled strategy binary (defaults to this executable)")
	flags.StringVar(&opts.project, "project-dir", "", "strategy project directory (defaults to the working directory)")
	flags.StringVar(&opts.data, "datadir", "", "research data directory (defaults to BanDataDir)")
	flags.StringArrayVar(&opts.configs, "config", nil, "research YAML file path; may be repeated")
	flags.BoolVar(&opts.research, "allow-research-run", false, "allow research task submission, download and cancellation")
}

func (opts mcpLaunchOptions) projectDir() (string, error) {
	if opts.project == "" {
		opts.project = "."
	}
	return mcpAbsolutePath(opts.project, "--project-dir")
}

func (opts mcpLaunchOptions) launch() (mcpClientEntry, error) {
	var entry mcpClientEntry
	var err error
	if opts.binary == "" {
		opts.binary, err = os.Executable()
		if err != nil {
			return entry, fmt.Errorf("find current executable: %w", err)
		}
	}
	binary, err := mcpAbsolutePath(opts.binary, "--binary")
	if err != nil {
		return entry, err
	}
	if runtime.GOOS == "windows" && !strings.EqualFold(filepath.Ext(binary), ".exe") {
		return entry, fmt.Errorf("--binary must be a compiled .exe on Windows")
	}
	project, err := opts.projectDir()
	if err != nil {
		return entry, err
	}
	if opts.data == "" {
		opts.data = os.Getenv("BanDataDir")
	}
	if opts.data == "" {
		return entry, fmt.Errorf("--datadir or BanDataDir is required")
	}
	data, err := mcpAbsolutePath(opts.data, "--datadir")
	if err != nil {
		return entry, err
	}
	configs := make([]string, 0, len(opts.configs))
	for _, path := range opts.configs {
		path, err := mcpAbsolutePath(path, "--config")
		if err != nil {
			return entry, err
		}
		configs = append(configs, path)
	}
	return mcp.NewStdioConfig(binary, project, data, opts.research, configs), nil
}

func mcpAbsolutePath(path, flag string) (string, error) {
	// Some clients expand environment references in command and args.
	if path == "" || !utf8.ValidString(path) || strings.Contains(path, "${") ||
		strings.ContainsFunc(path, unicode.IsControl) {
		return "", fmt.Errorf("%s requires a literal filesystem path", flag)
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("resolve %s: %w", flag, err)
	}
	if !utf8.ValidString(abs) || strings.Contains(abs, "${") || strings.ContainsFunc(abs, unicode.IsControl) {
		return "", fmt.Errorf("%s resolves to an unsupported filesystem path", flag)
	}
	return abs, nil
}

func checkMCPDir(path, flag string) error {
	info, err := os.Stat(path)
	if err != nil || !info.IsDir() {
		return fmt.Errorf("%s must point to an accessible directory", flag)
	}
	dir, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("%s must point to a readable directory", flag)
	}
	return dir.Close()
}

func validateMCPClient(client string) error {
	switch client {
	case "claude-code", "claude-desktop", "codex", "cursor":
		return nil
	default:
		return fmt.Errorf("--client must be claude-code, claude-desktop, codex, or cursor")
	}
}

func newMCPConfigCommand() *cobra.Command {
	var opts mcpLaunchOptions
	var client, mcpURL, role, name, account, tokenEnv string
	cmd := &cobra.Command{
		Use: "config", Short: "print a Banbot MCP client configuration", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if mcpURL != "" {
				return printRemoteSnippet(cmd, client, mcpURL, role, name, account, tokenEnv)
			}
			if err := validateMCPClient(client); err != nil {
				return err
			}
			entry, err := opts.launch()
			if err != nil {
				return err
			}
			snippet, err := entry.Snippet(client)
			if err != nil {
				return err
			}
			_, err = cmd.OutOrStdout().Write(snippet)
			return err
		},
	}
	opts.bind(cmd)
	cmd.Flags().StringVar(&client, "client", "", "MCP client to configure")
	cmd.Flags().StringVar(&mcpURL, "url", "", "print a remote HTTP entry for this MCP endpoint instead of stdio")
	cmd.Flags().StringVar(&role, "role", "research", "remote entry role: research, live or fleet")
	cmd.Flags().StringVar(&name, "name", "", "remote live entry robot name")
	cmd.Flags().StringVar(&account, "account", "", "remote live entry account (X-Account)")
	cmd.Flags().StringVar(&tokenEnv, "token-env", "BANBOT_MCP_TOKEN", "environment variable the snippet references")
	return cmd
}

func newMCPScaffoldCommand() *cobra.Command {
	var opts mcpLaunchOptions
	var apply bool
	cmd := &cobra.Command{
		Use: "scaffold", Short: "add agent guidance and a read-only MCP example to a strategy project", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if !apply {
				return fmt.Errorf("--apply is required to write scaffold files")
			}
			project, err := opts.projectDir()
			if err != nil {
				return err
			}
			if err := editor.WriteAgentScaffold(project); err != nil {
				return err
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), "Agent scaffold ready. See AGENTS.md and .mcp.json.example.")
			return err
		},
	}
	cmd.Flags().StringVar(&opts.project, "project-dir", "", "strategy project directory (defaults to the working directory)")
	cmd.Flags().BoolVar(&apply, "apply", false, "write missing scaffold files")
	return cmd
}
