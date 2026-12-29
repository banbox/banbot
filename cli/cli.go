// Package cli is the command-line front end of banbot: the Cobra command tree (one subpackage per command
// group, each command with its own flag struct), the command registry for embedding applications, and the
// process entry points RunCmd and Execute. It sits above package entry, the composition root: commands parse
// flags into typed options and hand them to entry.
package cli

import (
	"context"
	"errors"
	"fmt"

	"io"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"syscall"

	"github.com/banbox/banbot/cli/cmdkit"
	clidata "github.com/banbox/banbot/cli/data"
	cliinstrument "github.com/banbox/banbot/cli/instrument"
	clikline "github.com/banbox/banbot/cli/kline"
	clilive "github.com/banbox/banbot/cli/live"
	climcp "github.com/banbox/banbot/cli/mcp"
	cliopt "github.com/banbox/banbot/cli/opt"
	cliresearch "github.com/banbox/banbot/cli/research"
	cliseries "github.com/banbox/banbot/cli/series"
	clitick "github.com/banbox/banbot/cli/tick"
	clitool "github.com/banbox/banbot/cli/tool"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/entry"
	"github.com/banbox/banbot/internal/botlease"
	"github.com/banbox/banbot/internal/botstatus"
	"github.com/banbox/banbot/internal/goroutine"
	_ "github.com/banbox/banbot/strat/examples" // registers the built-in example strategies (group "examples")
	"github.com/banbox/banbot/web"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/sasha-s/go-deadlock"
	"github.com/spf13/cobra"
	"go.uber.org/zap"
)

// RunCmd is the main function of the banbot binary: it creates the App, sets the process up, executes the
// command line and exits with the command's status.
func RunCmd() { NewApp().RunCmd() }

// RunCmd sets the process up, executes the command line and exits with the command's status.
func (a *App) RunCmd() {
	entry.SetupProcess()
	defer func() {
		if recovered := recover(); recovered != nil {
			if badParam, ok := config.AsBadParamError(recovered); ok {
				exitCode := 1
				if cmdkit.ErrorFormatJSON(os.Args[1:]) {
					exitCode = cmdkit.WriteFatalJSON(os.Stderr, badParam.BanError())
				} else {
					writeCommandError(os.Stderr, badParam.BanError())
				}
				a.root.StopAndWaitProcesses()
				os.Exit(exitCode)
			}
			_, _ = fmt.Fprintf(os.Stderr, "banbot panic raw stack:\n%s", debug.Stack())
			if err, ok := recovered.(*errs.Error); ok {
				log.Error("banbot panic", zap.Any("error", err))
			} else {
				log.Error("banbot panic", zap.Any("error", recovered), zap.Stack("stack"))
			}
			a.root.StopAndWaitProcesses()
			os.Exit(1)
		}
		a.root.StopAndWaitProcesses()
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopSignals := a.installSignalHandler(cancel)
	defer stopSignals()
	deadlock.Opts.Disable = true
	a.root.OwnProcessDisplay()
	cobra.MousetrapHelpText = ""
	if err := a.ExecuteContext(climcp.StdioContext(cmdkit.WithProcessStreams(ctx), os.Args[1:]), os.Args[1:]); err != nil {
		code := 1
		jsonErrors := cmdkit.ErrorFormatJSON(os.Args[1:])
		var exit cmdkit.ExitError
		var jsonExit cmdkit.QueryExit
		if errors.As(err, &jsonExit) {
			code = jsonExit.Code
		} else if errors.As(err, &exit) {
			code = exit.Code
			if exit.Message != "" {
				if jsonErrors {
					_, _ = cmdkit.WriteFatalLine(os.Stderr, "command_failed", exit.Message)
				} else {
					writeCommandError(os.Stderr, err)
				}
			}
		} else if jsonErrors {
			reportStartRefusal(err)
			code = cmdkit.WriteFatalJSON(os.Stderr, err)
		} else {
			reportStartRefusal(err)
			writeCommandError(os.Stderr, err)
			if errors.Is(err, botlease.ErrSuperseded) {
				code = cmdkit.ExitConfig
			}
		}
		a.root.StopAndWaitProcesses()
		os.Exit(code)
	}
}

// reportStartRefusal keeps the reason of a refused start in the status file, for a host that cannot read stderr.
func reportStartRefusal(err error) {
	fatal, _ := cmdkit.ClassifyError(err)
	if fatal.Reason == "" {
		return
	}
	params := map[string]any{"reason": fatal.Reason, "code": fatal.Code}
	if len(fatal.Params) > 0 {
		params["fields"] = fatal.Params
	}
	botstatus.Set(botstatus.StartRefused, fatal.Reason, botstatus.Clip(fatal.Message), params)
}

func writeCommandError(w io.Writer, err error) {
	if w == nil || err == nil {
		return
	}
	text := err.Error()
	// A failure with a stable code is the operator's to fix: the call stack only hides the message.
	// Internal errors keep theirs for bug reports.
	if failure, _ := cmdkit.ClassifyError(err); failure.Code != "internal_error" {
		if i := strings.Index(text, "\n  at "); i >= 0 {
			text = text[:i]
		}
	}
	_, _ = fmt.Fprintln(w, "Error:", text)
}

// Execute runs banbot with an explicit argument list. It is separated from
// RunCmd so callers and tests can execute the Cobra command tree without exits.
func Execute(args []string) error { return NewApp().Execute(args) }

// Execute runs the App with an explicit argument list.
func (a *App) Execute(args []string) error {
	return a.ExecuteContext(context.Background(), args)
}

// ExecuteContext carries caller cancellation to explicit task/session owners,
// including archive-only tasks that never register a database Runtime.
func ExecuteContext(ctx context.Context, args []string) error {
	return NewApp().ExecuteContext(ctx, args)
}

// ExecuteContext runs the App with an explicit argument list; every command sees the App's Root in its context.
func (a *App) ExecuteContext(ctx context.Context, args []string) (execErr error) {
	if ctx == nil {
		return fmt.Errorf("command context is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			if badParam, ok := config.AsBadParamError(recovered); ok {
				execErr = badParam.BanError()
				return
			}
			panic(recovered)
		}
	}()
	ctx = entry.WithRoot(ctx, a.root)
	command := a.NewRootCommand()
	if rest := stripRootFlags(args); isImplicitWebInvocation(rest) {
		// `banbot --port 8000`: the web command has no root flags, so a leading --error-format is consumed
		// here (the failure format is read from the raw arguments, see cmdkit.ErrorFormatJSON)
		command = a.newWebCommand()
		command.SilenceErrors = true
		command.SilenceUsage = true
		args = rest
	}
	if cmdkit.SetJSONQueryInvocation(command, args) {
		cmdkit.ReserveJSONStdout(ctx, command)
	}
	command.SetArgs(args)
	return command.ExecuteContext(ctx)
}

// stripRootFlags returns args without the root persistent flags (`--error-format`) that lead the command
// line, so the first remaining word is the subcommand (or a flag of the implicit `web` command).
func stripRootFlags(args []string) []string {
	rest := args
	for len(rest) > 0 {
		switch {
		case rest[0] == "--error-format" && len(rest) > 1:
			rest = rest[2:]
		case strings.HasPrefix(rest[0], "--error-format="):
			rest = rest[1:]
		default:
			return rest
		}
	}
	return rest
}

func isImplicitWebInvocation(args []string) bool {
	if len(args) == 0 || !strings.HasPrefix(args[0], "--") {
		return false
	}
	switch args[0] {
	case "--help", "--version":
		return false
	default:
		return true
	}
}

// newWebCommand is `web`: the Web workbench, whose in-process executor replays queued back-tests through the
// `backtest` command's flag parser.
func (a *App) newWebCommand() *cobra.Command {
	return web.NewDevCommandWithFactory(entry.NewDevWebServer(a.root, cliresearch.ParseBacktestTask))
}

// NewRootCommand builds the complete Cobra command tree of a fresh App.
func NewRootCommand() *cobra.Command { return NewApp().NewRootCommand() }

// NewRootCommand builds the complete Cobra command tree of the App. The App's Root is the command tree's
// context, so a tree run with plain Execute carries it as well as one run through ExecuteContext.
func (a *App) NewRootCommand() *cobra.Command {
	a.treeMu.Lock()
	defer a.treeMu.Unlock()
	root := &cobra.Command{
		Use:           "banbot",
		Short:         "Banbot quantitative trading and data tools",
		Version:       core.Version,
		Args:          cobra.NoArgs,
		SilenceErrors: true,
		SilenceUsage:  true,
		RunE:          func(command *cobra.Command, _ []string) error { return a.runDefaultWeb(command.Context()) },
	}
	root.CompletionOptions.DisableDefaultCmd = true
	root.PersistentFlags().String("error-format", "text", "failure output: text, or json (one {schema_version, code, message} line on stderr and a classified exit status)")
	root.SetFlagErrorFunc(func(_ *cobra.Command, err error) error { return &cmdkit.UsageError{Err: err} })
	root.SetVersionTemplate("banbot {{.Version}}\n")

	extraGroups, extraCommands := a.registrySnapshot()
	groups := make(map[string]*cobra.Command, len(commandGroups)+len(extraGroups))
	allGroups := append(append([]commandGroup{}, commandGroups...), extraGroups...)
	for _, group := range allGroups {
		command := &cobra.Command{
			Use:   group.name,
			Short: group.help,
			Args:  cobra.NoArgs,
			RunE: func(command *cobra.Command, _ []string) error {
				return command.Help()
			},
		}
		groups[group.name] = command
		root.AddCommand(command)
	}

	root.SetContext(entry.WithRoot(context.Background(), a.root))
	a.registerBuiltInCommands(root, groups)
	registerExtraCommands(root, groups, extraCommands)
	return root
}

func (a *App) runDefaultWeb(ctx context.Context) error {
	command := a.newWebCommand()
	command.SetArgs([]string{})
	return command.ExecuteContext(ctx)
}

func (a *App) installSignalHandler(cancel context.CancelFunc) func() {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	done := make(chan struct{})
	goroutine.Detached("cli.App.installSignalHandler", func() {
		select {
		case <-sigChan:
		case <-done:
			return
		}
		cancel()
		// Stop is only cancellation. Wait for each explicit Runtime owner to
		// join callbacks and flush state before the command returns; os.Exit
		// would bypass the entry/session defers that close storage and exchange
		// resources.
		a.root.StopAndWaitProcesses()
	})
	return func() { signal.Stop(sigChan); close(done) }
}

// registerBuiltInCommands is the command table: the group each command belongs to ("" is the root).
func (a *App) registerBuiltInCommands(root *cobra.Command, groups map[string]*cobra.Command) {
	add := func(parent string, command *cobra.Command) {
		if parent == "" {
			root.AddCommand(command)
			return
		}
		groups[parent].AddCommand(command)
	}

	add("", clilive.NewTrade())
	add("", clitool.NewInternal())
	add("", cliresearch.NewBacktest())
	add("", clitool.NewVersion())
	add("tool", clitool.NewCompareBacktests())
	add("tool", clitool.NewBacktestSummary())
	add("tool", clitool.NewFactorAnalysis())
	add("tool", clitool.NewFactorSnapshot())
	add("tool", clitool.NewDoctor())
	add("tool", clitool.NewTaskStatus())
	add("tool", clitool.NewValidateConfig())
	add("tool", clitool.NewCheckAccount())
	add("tool", clitool.NewCheckLedger())
	add("tool", clitool.NewNewLedger())
	add("tool", clitool.NewReleaseLease())
	add("tool", clitool.NewPositionMode())
	add("tool", clitool.NewConfigUpgrade())
	add("tool", clitool.NewMigrateStrategy())
	add("tool", clitool.NewCompareOrders())
	add("tool", clitool.NewSDKImports())
	add("tool", clitool.NewSymbols())
	add("tool", clitool.NewMarketSnapshot())
	add("tool", clitool.NewMarkets())
	add("tool", clitool.NewMarketBlock())
	add("tool", clitool.NewSuggestValues())
	add("tool", clitool.NewCalendar())
	add("tool", clitool.NewRanges())
	add("tool", clitool.NewBars())
	add("tool", clitool.NewFXRates())
	add("tool", clitool.NewCapabilities())
	add("tool", clitool.NewFinRows())
	add("tool", clitool.NewConstituents())
	add("tool", clitool.NewYieldCurve())
	add("tool", clitool.NewExprCatalog())
	add("tool", clitool.NewVenues())
	add("tool", clitool.NewSid())
	add("tool", clitool.NewInstrumentNames())
	add("tool", clitool.NewDBMigrate())
	add("tool", clitool.NewInstallQuestDB())
	add("tool", clitool.NewInstallUI())
	add("", cliresearch.NewResearch())
	cliresearch.AddExpressionCommands(root)
	cliresearch.AddFactorSessionCommands(root)
	add("", clilive.NewHub())
	add("", cliopt.NewOptimize())
	add("", clitool.NewInit())
	add("", cliopt.NewBtOpt())
	add("", a.newWebCommand())
	add("", climcp.NewCommand(entry.NewDevMCPServer(a.root)))
	add("", clitool.NewInspect())

	add("data", clidata.NewExport())
	add("data", clidata.NewImport())
	add("data", clidata.NewArchive())

	add("kline", clikline.NewDown())
	add("kline", clikline.NewRepairRanges())
	add("kline", clikline.NewLoad())
	add("kline", clikline.NewAgg())
	add("kline", clikline.NewExport())
	add("kline", clikline.NewPurge())
	add("kline", clikline.NewCorrect())
	add("kline", clikline.NewVerify())
	add("kline", clikline.NewRanges())
	add("kline", clikline.NewAdjCalc())
	add("kline", clikline.NewAdjExport())

	add("series", cliseries.NewDown())
	add("series", cliseries.NewList())
	add("series", cliseries.NewFinDown())
	add("series", cliseries.NewRefSync())

	add("instrument", cliinstrument.NewImportRules())

	add("tick", clitick.NewConvert())
	add("tick", clitick.NewToKline())

	add("tool", cliopt.NewCollectOpt())
	add("tool", cliopt.NewSimBt())
	add("tool", cliopt.NewTestPickers())
	add("tool", clitool.NewDataServer())
	add("tool", clitool.NewCalcPerfs())
	add("tool", clitool.NewCorr())
	add("tool", clitool.NewMergeAssets())
	add("tool", clitool.NewDataAudit())
	add("tool", clilive.NewCompareOrders())
	add("tool", clitool.NewListStrats())
	add("tool", cliopt.NewBtFactors())
	add("tool", cliopt.NewBtResult())

	add("live", clilive.NewDownOrders())
	add("live", clilive.NewCloseOrders())
}
