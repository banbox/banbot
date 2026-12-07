package entry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/banbox/banbot/research"
	"github.com/banbox/banbot/web/dev"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/scriptmcp"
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

func newMCPCommand(factory dev.ServerFactory) *cobra.Command {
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
				registry := server.MCPRegistry().WithAllowedTools(mcpReadOnlyTool)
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
	flags.StringVar(&args.LogLevel, "level", "info", "logging level")
	flags.StringVar(&args.LogFile, "logfile", "", "log file path")
	flags.StringVar(&args.TimeZone, "tz", "", "IANA display timezone; defaults to the host timezone")
	flags.BoolVar(&args.MCPWrite, "mcp-write", false, "enable MCP source editing and builds")
	flags.BoolVar(&readOnly, "read-only", false, "only expose read-only research tools")
	flags.StringVar(&args.StrategyDir, "project-dir", "", "strategy project directory")
	flags.StringVar(&researchRoot, "research-root", "", "explicit root for external strategy research runs")
	command.AddCommand(newMCPConfigCommand(), newMCPInstallCommand(), newMCPDoctorCommand(), newMCPScaffoldCommand())
	command.AddCommand(newMCPGatewayCommand(), newMCPConnectCommand(), newMCPTokenCommand(), newMCPSkillsCommand())
	return command
}

func mcpReadOnlyTool(name string) bool {
	switch name {
	case "list_strategies", "get_strategy_source", "get_strategy_params",
		"backtest_preflight", "get_task", "list_tasks", "get_task_center_status", "list_backtests", "get_backtest_summary",
		"get_backtest_orders", "get_backtest_signals", "search_backtest_logs",
		"compare_backtest_results", "compare_backtests", "get_optimize_trials",
		"list_symbols", "get_series_schema", "query_series", "get_data_coverage",
		"get_kb", "get_config_schema", "list_skills", "get_skill", "get_strategy_research_guide",
		"research_status", "research_protocol", "research_check", "research_summary", "research_prune_preview",
		// Coverage reads of the research Web UI. Setup reads are masked by the service.
		"get_kline", "get_indicator_catalog", "calc_indicator", "get_symbol_info", "get_symbol_gaps",
		"get_backtest_benchmark", "get_opt_trial_detail", "get_task_artifact",
		"get_onboarding_status", "get_setup_config", "get_setup_yaml", "preview_setup_config",
		"factor_validate", "factor_draft", "factor_params_draft", "factor_research_status", "factor_research_artifact",
		"get_deploy_package_status",
		// Live approval limits: read-only, credential-free.
		"list_approval_rules":
		return true
	default:
		return scriptmcp.IsReadTool(name)
	}
}
