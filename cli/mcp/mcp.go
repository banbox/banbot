package mcp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/research"
	"github.com/banbox/banbot/web/dev"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg/log"
	"github.com/spf13/cobra"
	"go.uber.org/zap/zapcore"
)

type mcpStdoutKey struct{}

// StdioContext: RunCmd owns the process streams. Embedded Cobra callers keep their own
// streams, while a stdio child reserves its original stdout for the SDK.
func StdioContext(ctx context.Context, args []string) context.Context {
	if len(args) == 0 || args[0] != "mcp" {
		return ctx
	}
	if len(args) > 1 && !strings.HasPrefix(args[1], "-") {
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

func NewCommand(factory dev.ServerFactory) *cobra.Command {
	args := &dev.CmdArgs{}
	var readOnly bool
	var researchRoot string
	command := &cobra.Command{
		Use: "mcp", Short: "serve developer research tools over MCP stdio", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if readOnly && args.MCPWrite {
				return fmt.Errorf("--read-only and --mcp-write cannot be combined")
			}
			if err := research.CaptureExecutable(); err != nil {
				return err
			}
			// An empty --project-dir (an unset plugin option) asks for detection.
			detected := args.StrategyDir == "" && cmd.Flags().Changed("project-dir")
			if detected {
				if config.ResolveDataDir(args.DataDir) == "" {
					return noDataDir()
				}
				dir, err := detectProjectDir()
				if err != nil {
					return err
				}
				args.StrategyDir = dir
			}
			if args.StrategyDir != "" {
				var err error
				args.StrategyDir, err = mcpAbsolutePath(args.StrategyDir, "--project-dir")
				if err != nil {
					return err
				}
				if err := checkMCPDir(args.StrategyDir, "--project-dir"); err != nil {
					return err
				}
			}
			server, cleanup, err := factory(args)
			if err != nil {
				// A plugin user sees only this process: say where setup happens.
				if detected {
					err = fmt.Errorf("%w; finish the workspace setup with `bot web --datadir <data directory>`, then restart this client", err)
				}
				return err
			}
			if cleanup != nil {
				defer cleanup()
			}
			if err := server.SetResearchRoot(researchRoot); err != nil {
				return err
			}
			input, ok := cmd.InOrStdin().(io.ReadCloser)
			if !ok {
				input = io.NopCloser(cmd.InOrStdin())
			}
			output, ok := cmd.Context().Value(mcpStdoutKey{}).(io.Writer)
			if !ok {
				output = cmd.OutOrStdout()
			}
			if readOnly {
				if err := server.RecoverTaskExecutions(); err != nil {
					return err
				}
				registry := server.MCPRegistry().ReadOnly()
				err := registry.RunStdio(cmd.Context(), input, output, mcp.Read)
				if errors.Is(err, context.Canceled) && cmd.Context().Err() != nil {
					return nil
				}
				return err
			}
			return server.RunMCPStdio(cmd.Context(), input, output, args.MCPWrite)
		},
	}
	flags := command.Flags()
	flags.StringVar(&args.DataDir, "datadir", "", "path to the data directory")
	flags.StringArrayVar((*[]string)(&args.Configs), "config", nil, "config path; may be repeated")
	flags.StringVar(&args.ConfigData, "config-data", "", "inline YAML config")
	flags.BoolVar(&args.NoEnvExpand, config.NoEnvExpandFlag, false, config.NoEnvExpandUsage)
	flags.StringVar(&args.LogLevel, "level", "info", "logging level")
	flags.StringVar(&args.LogFile, "logfile", "", "log file path")
	flags.StringVar(&args.TimeZone, "tz", "", "IANA display timezone; defaults to the host timezone")
	flags.BoolVar(&args.MCPWrite, "mcp-write", false, "enable MCP source editing and builds")
	flags.BoolVar(&readOnly, "read-only", false, "only expose read-only research tools")
	flags.StringVar(&args.StrategyDir, "project-dir", "", "strategy project directory")
	flags.StringVar(&researchRoot, "research-root", "", "explicit root for external strategy research runs")
	command.AddCommand(newMCPConfigCommand(), newMCPInstallCommand(), newMCPDoctorCommand(), newMCPScaffoldCommand())
	command.AddCommand(newMCPGatewayCommand(), newMCPConnectCommand(), newMCPTokenCommand(), newMCPSkillsCommand(), newMCPStatusCommand(), newMCPSetupCommand())
	return command
}
