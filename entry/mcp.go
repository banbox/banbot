package entry

import (
	"context"
	"io"
	"os"

	"github.com/banbox/banbot/web/dev"
	"github.com/banbox/banexg/log"
	"github.com/spf13/cobra"
	"go.uber.org/zap/zapcore"
)

type mcpStdoutKey struct{}

// RunCmd owns the process streams. Embedded Cobra callers keep their own
// streams, while a stdio child reserves its original stdout for the SDK.
func processMCPStdio(ctx context.Context, args []string) context.Context {
	if len(args) == 0 || args[0] != "mcp" {
		return ctx
	}
	for _, arg := range args[1:] {
		if arg == "-h" || arg == "--help" {
			return ctx
		}
	}
	ctx = context.WithValue(ctx, mcpStdoutKey{}, io.Writer(os.Stdout))
	os.Stdout = os.Stderr
	logger, props, err := log.InitLoggerWithWriteSyncer(&log.Config{Level: "info"},
		zapcore.Lock(zapcore.AddSync(os.Stderr)), nil)
	if err == nil {
		log.ReplaceGlobals(logger, props)
	}
	return ctx
}

func newMCPCommand(factory dev.ServerFactory) *cobra.Command {
	args := &dev.CmdArgs{}
	command := &cobra.Command{
		Use: "mcp", Short: "serve developer research tools over MCP stdio", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			server, cleanup, err := factory(args)
			if err != nil {
				return err
			}
			defer cleanup()
			input, ok := cmd.InOrStdin().(io.ReadCloser)
			if !ok {
				input = io.NopCloser(cmd.InOrStdin())
			}
			output, ok := cmd.Context().Value(mcpStdoutKey{}).(io.Writer)
			if !ok {
				output = cmd.OutOrStdout()
			}
			return server.RunMCPStdio(cmd.Context(), input, output, args.MCPWrite)
		},
	}
	flags := command.Flags()
	flags.StringVar(&args.DataDir, "datadir", "", "path to the data directory")
	flags.StringArrayVar((*[]string)(&args.Configs), "config", nil, "config path; may be repeated")
	flags.StringVar(&args.ConfigData, "config-data", "", "inline YAML config")
	flags.StringVar(&args.LogLevel, "level", "info", "logging level")
	flags.StringVar(&args.LogFile, "logfile", "", "log file path")
	flags.StringVar(&args.TimeZone, "tz", "", "IANA display timezone; defaults to the host timezone")
	flags.BoolVar(&args.MCPWrite, "mcp-write", false, "enable MCP source editing and builds")
	command.AddCommand(newMCPGatewayCommand())
	return command
}
