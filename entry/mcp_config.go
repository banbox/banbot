package entry

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/banbox/banbot/web/dev"
	"github.com/pelletier/go-toml/v2"
	"github.com/spf13/cobra"
)

const mcpManagedEnv = "BANBOT_MCP_MANAGED"

type mcpLaunchOptions struct {
	binary, project, data string
	configs               []string
	research              bool
}

type mcpClientEntry struct {
	Command string            `json:"command" toml:"command"`
	Args    []string          `json:"args" toml:"args"`
	Env     map[string]string `json:"env" toml:"env"`
}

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
	entry := mcpClientEntry{Env: map[string]string{mcpManagedEnv: "1"}}
	var err error
	if opts.binary == "" {
		opts.binary, err = os.Executable()
		if err != nil {
			return entry, fmt.Errorf("find current executable: %w", err)
		}
	}
	if entry.Command, err = mcpAbsolutePath(opts.binary, "--binary"); err != nil {
		return entry, err
	}
	if runtime.GOOS == "windows" && !strings.EqualFold(filepath.Ext(entry.Command), ".exe") {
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
	entry.Args = []string{"mcp", "--project-dir", project, "--datadir", data}
	if !opts.research {
		entry.Args = append(entry.Args, "--read-only")
	}
	for _, path := range opts.configs {
		path, err := mcpAbsolutePath(path, "--config")
		if err != nil {
			return entry, err
		}
		entry.Args = append(entry.Args, "--config", path)
	}
	return entry, nil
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

func mcpClientSnippet(client string, entry mcpClientEntry) ([]byte, error) {
	servers := map[string]mcpClientEntry{"banbot": entry}
	if client == "codex" {
		raw, err := toml.Marshal(map[string]any{"mcp_servers": servers})
		if err != nil {
			return nil, err
		}
		// Avoid redeclaring a parent table already present in the client config.
		return []byte(strings.TrimPrefix(string(raw), "[mcp_servers]\n")), nil
	}
	raw, err := json.MarshalIndent(map[string]any{"mcpServers": servers}, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(raw, '\n'), nil
}

func newMCPConfigCommand() *cobra.Command {
	var opts mcpLaunchOptions
	var client string
	cmd := &cobra.Command{
		Use: "config", Short: "print a Banbot MCP client configuration", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := validateMCPClient(client); err != nil {
				return err
			}
			entry, err := opts.launch()
			if err != nil {
				return err
			}
			snippet, err := mcpClientSnippet(client, entry)
			if err != nil {
				return err
			}
			_, err = cmd.OutOrStdout().Write(snippet)
			return err
		},
	}
	opts.bind(cmd)
	cmd.Flags().StringVar(&client, "client", "", "MCP client to configure")
	return cmd
}

func newMCPScaffoldCommand() *cobra.Command {
	var opts mcpLaunchOptions
	cmd := &cobra.Command{
		Use: "scaffold", Short: "add agent guidance and a read-only MCP example to a strategy project", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			project, err := opts.projectDir()
			if err != nil {
				return err
			}
			if err := dev.WriteAgentScaffold(project); err != nil {
				return err
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), "Agent scaffold ready. See AGENTS.md and .mcp.json.example.")
			return err
		},
	}
	cmd.Flags().StringVar(&opts.project, "project-dir", "", "strategy project directory (defaults to the working directory)")
	return cmd
}
