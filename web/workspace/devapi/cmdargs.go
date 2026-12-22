package devapi

import (
	"context"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/pkg/sysx"
	"github.com/spf13/cobra"
)

type CmdArgs struct {
	Port           int
	Host           string
	Configs        config.ArrString
	ConfigData     string
	DataDir        string
	StrategyDir    string
	LogLevel       string
	LogFile        string
	TimeZone       string
	Password       string
	MCP            bool
	MCPOptional    bool // MCP enabled only by default: a listen failure is not fatal
	MCPWrite       bool
	MCPPort        int
	FactorResearch bool
	NoEnvExpand    bool // reject ${VAR} in the server's own --config files / --config-data instead of expanding them
	EnvExpand      bool // expand ${VAR} of request-supplied configuration from the server environment
	OpenBrowser    bool // open the Web UI in the default browser once the listener is up
	// Context is the command context; the server stops when it is cancelled (SIGINT/SIGTERM).
	Context context.Context
}

// WebCommand is the `web` command: it binds the flags to a CmdArgs and hands it to run.
func WebCommand(run func(*CmdArgs) error) *cobra.Command {
	ag := &CmdArgs{}
	defHost := "127.0.0.1"
	if sysx.IsDocker() {
		defHost = "0.0.0.0"
	}
	command := &cobra.Command{
		Use:   "web",
		Short: "run the Web UI",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			// MCP is on by default; a busy default port only warns, an explicit choice still fails.
			ag.MCPOptional = ag.MCP && !cmd.Flags().Changed("mcp") && !cmd.Flags().Changed("mcp-port")
			ag.Context = cmd.Context()
			return run(ag)
		},
	}
	f := command.Flags()
	f.IntVar(&ag.Port, "port", 8000, "port to listen on")
	f.StringVar(&ag.Host, "host", defHost, "host IP to bind")
	f.StringVar(&ag.LogLevel, "level", "info", "logging level")
	f.StringVar(&ag.TimeZone, "tz", "", "IANA display timezone; defaults to the host timezone")
	f.StringVar(&ag.DataDir, "datadir", "", "path to the data directory")
	f.StringVar(&ag.Password, "password", "", "password required to access the Web UI")
	f.StringVar(&ag.ConfigData, "config-data", "", "inline YAML config")
	f.StringArrayVar((*[]string)(&ag.Configs), "config", nil, "config path; may be repeated")
	f.StringVar(&ag.LogFile, "logfile", "", "log file path; defaults to the system temp directory")
	f.BoolVar(&ag.MCP, "mcp", true, "serve the developer MCP HTTP endpoint (use --mcp=false to disable)")
	f.BoolVar(&ag.MCPWrite, "mcp-write", true, "allow MCP source editing and builds (use --mcp-write=false for read/run only)")
	f.BoolVar(&ag.FactorResearch, "factor-research", false, "enable archive research jobs in the developer Web UI (requires --password)")
	f.IntVar(&ag.MCPPort, "mcp-port", 8001, "MCP HTTP port on 127.0.0.1")
	f.BoolVar(&ag.NoEnvExpand, config.NoEnvExpandFlag, false, config.NoEnvExpandUsage)
	f.BoolVar(&ag.EnvExpand, "env-expand", false, "let ${VAR} in configuration submitted through the Web UI or API read the server environment (the server's own --config files expand unless --no-env-expand)")
	f.BoolVar(&ag.OpenBrowser, "open", true, "open the Web UI in the default browser after startup (loopback hosts on a desktop only; use --open=false to disable)")
	return command
}
