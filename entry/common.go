package entry

import (
	"fmt"
	climcp "github.com/banbox/banbot/cli/mcp"
	"sync"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/registry"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/tools"
	"github.com/banbox/banbot/web"
	"github.com/banbox/banexg/errs"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

type FuncEntry = func(args *config.CmdArgs) *errs.Error
type flagBinder func(args *config.CmdArgs, flags *pflag.FlagSet)

type commandGroup struct {
	name string
	help string
}

type registeredCommand struct {
	parent  string
	command *cobra.Command
	factory CommandFactory
}

// CommandFactory constructs a fresh Cobra command for one root tree.
type CommandFactory func() *cobra.Command

var (
	commandGroups = []commandGroup{
		{name: "data", help: "export, import and archive data"},
		{name: "kline", help: "manage kline data"},
		{name: "series", help: "manage custom series data"},
		{name: "instrument", help: "manage the instrument master"},
		{name: "tick", help: "manage tick data"},
		{name: "tool", help: "run maintenance and analysis tools"},
		{name: "live", help: "manage live orders"},
	}
	extraGroups       = registry.New[string, commandGroup]("entry.command-group")
	extraCommands     []registeredCommand
	commandRegistryMu sync.RWMutex
	rootCommandMu     sync.Mutex
)

// AddGroup registers a Cobra command group for applications embedding banbot.
func AddGroup(name, help string) {
	if name == "" {
		panic("command group name must not be empty")
	}
	commandRegistryMu.Lock()
	defer commandRegistryMu.Unlock()
	if hasGroupLocked(name) {
		return
	}
	extraGroups.MustRegister(name, commandGroup{name: name, help: help})
}

// AddCommand registers a Cobra command in the process-wide command registry.
// Command-specific flags should be local variables captured by RunE, so
// extending the CLI does not require CmdArgs changes.
func AddCommand(parent string, command *cobra.Command) {
	registerCommand(parent, command)
}

// AddCommandFactory registers an extension that can be materialized safely in
// multiple root trees. Prefer it when an embedding process builds more than
// one root or builds roots concurrently.
func AddCommandFactory(parent string, factory CommandFactory) {
	if factory == nil {
		panic("command factory must not be nil")
	}
	commandRegistryMu.Lock()
	defer commandRegistryMu.Unlock()
	if parent != "" && !hasGroupLocked(parent) {
		panic(fmt.Sprintf("no command group found: %s", parent))
	}
	extraCommands = append(extraCommands, registeredCommand{parent: parent, factory: factory})
}

func registerCommand(parent string, command *cobra.Command) {
	if command == nil {
		panic("command must not be nil")
	}
	commandRegistryMu.Lock()
	defer commandRegistryMu.Unlock()
	if parent != "" && !hasGroupLocked(parent) {
		panic(fmt.Sprintf("no command group found: %s", parent))
	}
	extraCommands = append(extraCommands, registeredCommand{parent: parent, command: command})
}

func hasGroup(name string) bool {
	commandRegistryMu.RLock()
	defer commandRegistryMu.RUnlock()
	return hasGroupLocked(name)
}

func hasGroupLocked(name string) bool {
	for _, group := range commandGroups {
		if group.name == name {
			return true
		}
	}
	_, ok := extraGroups.Lookup(name)
	return ok
}

func commandRegistrySnapshot() ([]commandGroup, []registeredCommand) {
	commandRegistryMu.RLock()
	defer commandRegistryMu.RUnlock()
	groups := make([]commandGroup, 0, extraGroups.Len())
	for _, name := range extraGroups.Keys() {
		groups = append(groups, extraGroups.Get(name))
	}
	return groups, append([]registeredCommand(nil), extraCommands...)
}

func registerBuiltInCommands(root *cobra.Command, groups map[string]*cobra.Command) {
	add := func(parent string, command *cobra.Command) {
		if parent == "" {
			root.AddCommand(command)
			return
		}
		groups[parent].AddCommand(command)
	}

	add("", newStrategyTradeCommand())
	add("", newInternalCommand())
	add("", newStrategyBacktestCommand(nil))
	add("", newVersionCommand())
	add("tool", newBacktestCompareCommand())
	add("tool", newBacktestSummaryCommand())
	add("tool", newDoctorCommand())
	add("tool", newTaskStatusCommand())
	add("tool", newValidateConfigCommand())
	add("tool", newQuerySymbolsCommand())
	add("", newResearchCommand())
	addExpressionCommands(root)
	add("", newHubCommand())
	add("", newRuntimeConfigCommand("optimize", "run hyperparameter optimization", func(args *config.CmdArgs) *errs.Error { return runExplicitOptimization(args, opt.RunOptimize) }, true,
		bindOut, bindOptRounds, bindSampler, bindSamplerSeed, bindPicker, bindEachPairs, bindConcur, bindParallel, bindBTStrict, bindOptInternal))
	add("", newRuntimeConfigCommand("init", "initialize config.yml/config.local.yml in the data directory", runInit, true))
	add("", withAliases(newRuntimeConfigCommand("bt-opt", "run rolling backtests with hyperparameter optimization", func(args *config.CmdArgs) *errs.Error { return runExplicitOptimization(args, opt.RunBTOverOpt) }, true,
		bindReviewPeriod, bindRunPeriod, bindOptRounds, bindSampler, bindSamplerSeed, bindPicker, bindEachPairs,
		bindConcur, bindParallel, bindAlpha, bindPairPicker, bindBTStrict, bindOptInternal), "bt_opt"))
	add("", web.NewDevCommandWithFactory(newDevWebServer))
	add("", climcp.NewCommand(newDevMCPServer))
	add("", newInspectCommand())

	add("data", newRuntimeConfigCommand("export", "export data from the database to protobuf files", runDataExport, true,
		bindOut, bindConcur))
	add("data", newRuntimeConfigCommand("import", "import protobuf files into the database", runDataImport, true,
		bindIn, bindConcur))
	add("data", newFactorArchiveCommand())

	add("kline", newRuntimeConfigCommand("down", "download kline data from an exchange", runExplicitDownData, true,
		bindTimeRange, bindTimeStart, bindTimeEnd, bindPairs, bindTimeFrames, bindMedium))
	add("kline", newRuntimeConfigCommand("repair-ranges", "rebuild kline range metadata from stored bars", RunRepairKlineRanges, true,
		bindTimeRange, bindTimeStart, bindTimeEnd, bindPairs, bindTimeFrames, bindMarket))
	add("kline", newRuntimeConfigCommand("load", "load kline data from zip or CSV files", LoadKLinesToDB, true, bindIn, bindMarket))
	add("kline", newRuntimeConfigCommand("agg", "aggregate kline data into larger timeframes", AggKlineBigs, true,
		bindPairs, bindTimeFrames, bindMarket))
	add("kline", newRuntimeConfigCommand("export", "export kline data from the database to CSV files", runExportData, true,
		bindOut, bindPairs, bindTimeFrames, bindAdjustment, bindMarket))
	add("kline", newRuntimeConfigCommand("purge", "delete matching kline data", runPurgeData, true,
		bindRealExchange, bindPairs, bindTimeFrames, bindMarket))
	add("kline", newRuntimeConfigCommand("correct", "synchronize klines between timeframes", runKlineCorrect, true, bindPairs, bindMarket))
	add("kline", newRuntimeConfigCommand("verify", "verify kline data against series-range metadata", RunVerifyData, true,
		bindPairs, bindTables, bindBatchSize, bindMarket))
	add("kline", newQueryRangesCommand())
	add("kline", withAliases(newRuntimeConfigCommand("adj-calc", "recalculate adjustment factors", runKlineAdjFactors, true,
		bindOut, bindPairs, bindMarket), "adj_calc"))
	add("kline", withAliases(newRuntimeConfigCommand("adj-export", "export adjustment factors to CSV", runExportAdjFactors, true,
		bindOut, bindPairs, bindMarket), "adj_export"))

	add("series", newRuntimeConfigCommand("down", "download registered custom series", RunSeriesDown, true,
		bindTimeRange, bindTimeStart, bindTimeEnd, bindPairs, bindSeriesSources))
	add("series", newSeriesListCommand())
	add("series", newFinDownCommand())
	add("series", newRefSyncCommand())

	add("instrument", newImportRulesCommand())

	add("tick", newRuntimeConfigCommand("convert", "convert tick data formats", tools.RunFormatTick, true, bindIn, bindOut))
	add("tick", withAliases(newRuntimeConfigCommand("to-kline", "build klines from tick data", tools.Build1mWithTicks, true, bindIn, bindOut), "to_kline"))

	add("tool", withAliases(newRuntimeConfigCommand("collect-opt", "collect and rank optimization results", func(args *config.CmdArgs) *errs.Error { return runExplicitOptimization(args, opt.CollectOptLog) }, true,
		bindIn, bindPicker), "collect_opt"))
	add("tool", withAliases(newRuntimeConfigCommand("sim-bt", "run a backtest simulation from a report", runExplicitSimulation, true,
		bindIn, bindBTStrict), "sim_bt"))
	add("tool", withAliases(newRuntimeConfigCommand("test-pickers", "test pickers in rolling backtests", func(args *config.CmdArgs) *errs.Error { return runExplicitOptimization(args, opt.RunRollBTPicker) }, true,
		bindReviewPeriod, bindRunPeriod, bindOptRounds, bindSampler, bindSamplerSeed, bindEachPairs, bindConcur, bindParallel, bindPicker, bindPairPicker,
		bindBTStrict, bindOptInternal), "test_pickers"))
	add("tool", withAliases(newRuntimeConfigCommand("data-server", "serve a gRPC data feeder", runExplicitDataServer, true,
		bindListen, bindMaxMsgMB), "data_server"))
	add("tool", withAliases(newRuntimeConfigCommand("calc-perfs", "calculate Sharpe, Sortino, Ulcer Index and UPI for input data", tools.CalcFilePerfs, true,
		bindIn, bindInType, bindOut), "calc_perfs"))
	add("tool", newRuntimeConfigCommand("corr", "calculate a symbol correlation matrix", runExplicitCorrelation, true,
		bindOut, bindOutType, bindTimeFrames, bindBatchSize, bindRunEvery, bindMarket))
	add("tool", newMergeAssetsCommand())
	add("tool", newDataAuditCommand())
	add("tool", NewRuntimeCompareExgBTOrdersCommand())
	add("tool", newQueryListStratsCommand())
	add("tool", opt.NewBtFactorsCommandWithRun(runExplicitFactors))
	add("tool", withAliases(newRuntimeConfigCommand("bt-result", "build a backtest result from orders.gob and config", runExplicitReport, true,
		bindIn, bindOut, bindBTStrict), "bt_result"))
	add("tool", NewRuntimeKlineConsistencyCommand())

	add("live", NewRuntimeDownExgOrdersCommand())
	add("live", NewRuntimeTradeCloseCommand())
}

func withAliases(command *cobra.Command, aliases ...string) *cobra.Command {
	command.Aliases = append(command.Aliases, aliases...)
	return command
}

func registerExtraCommands(root *cobra.Command, groups map[string]*cobra.Command, commands []registeredCommand) {
	for _, item := range commands {
		command := item.command
		if item.factory != nil {
			command = item.factory()
		}
		if command == nil {
			panic("command factory returned nil")
		}
		if command.Parent() != nil {
			panic(fmt.Sprintf("command %q is already attached; use AddCommandFactory when building multiple roots", command.Name()))
		}
		if item.parent == "" {
			root.AddCommand(command)
			continue
		}
		groups[item.parent].AddCommand(command)
	}
}

func bindStakeAmount(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.Float64Var(&args.StakeAmount, "stake-amount", 0, "override stake_amount in config")
}

func bindPairs(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.RawPairs, "pairs", "", "comma-separated pairs")
}

func bindMarket(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.Market, "market", "", "market label to act on; required when the configuration has several markets")
}

func bindSpider(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.BoolVar(&args.WithSpider, "spider", false, "start the spider if it is not running")
}

func bindTimeRange(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.TimeRange, "timerange", "", "time range")
}

func bindTimeStart(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.TimeStart, "timestart", "", "start time in a supported time format")
}

func bindTimeEnd(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.TimeEnd, "timeend", "", "end time; requires --timestart")
}

func bindTimeFrames(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.RawTimeFrames, "timeframes", "", "comma-separated timeframes")
}

func bindMedium(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.Medium, "medium", "", "data medium: db or file")
}

func bindTables(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.RawTables, "tables", "", "comma-separated database tables")
}

func bindSeriesSources(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.RawTables, "tables", "", "comma-separated registered source names")
}

func bindProgress(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.PrgOut, "prg", "", "prefix for progress output")
}

func bindIn(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.InPath, "in", "", "input file or directory")
}

func bindInType(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.InType, "in-type", "", "input data type")
}

func bindOut(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.OutPath, "out", "", "output file or directory")
}

func bindOutType(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.OutType, "out-type", "", "output data type")
}

func bindAdjustment(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.AdjType, "adj", "", "kline adjustment: pre, post, or none")
}

func bindTimeZone(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.TimeZone, "tz", "", "IANA display and CLI input timezone; defaults to the host timezone")
}

func bindRealExchange(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.ExgReal, "exg-real", "", "listing scope (exchange identifier) of the instruments to purge; empty matches every scope")
}

func bindOptRounds(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.IntVar(&args.OptRounds, "opt-rounds", 30, "rounds per optimization job")
}

func bindSampler(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.Sampler, "sampler", "bayes", "optimization method: tpe, bayes, random, cmaes, ipop-cmaes, or bipop-cmaes")
}

func bindSamplerSeed(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.Int64Var(&args.SamplerSeed, "sampler-seed", 0, "random seed of the samplers (bayes, random, cmaes, tpe); a run is reproducible for a given seed and --parallel")
}

// bindOptInternal registers the flag the Web workbench passes to its worker; it is not part of the user-facing
// surface.
func bindOptInternal(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.WorkbenchSpec, "workbench-spec", "", "Web optimization workbench settings: JSON, or @file")
	_ = flags.MarkHidden("workbench-spec")
}

func bindOrderLifecycle(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.BoolVar(&args.OrderLifecycle, "order-lifecycle", false, "write order-lifecycle.jsonl next to a time-series backtest report")
}

func bindPicker(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.Picker, "picker", "good3", "method for selecting targets from optimization results")
}

func bindAlpha(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.Float64Var(&args.Alpha, "alpha", 1, "EMA smoothing factor for hyperparameter optimization")
}

func bindPairPicker(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.PairPicker, "pair-picker", "", "pair picker for hyperparameter optimization")
}

func bindEachPairs(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.BoolVar(&args.EachPairs, "each-pairs", false, "run once for each pair")
}

func bindConcur(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.IntVar(&args.Concur, "concur", 1, "number of policy groups optimized at the same time")
}

func bindParallel(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.IntVar(&args.Parallel, "parallel", 0, "number of trials evaluated at the same time in this process (0 = min(cpu cores, 8)); trials of all groups share these slots")
}

func bindReviewPeriod(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.ReviewPeriod, "review-period", "3y", "optimization review period")
}

func bindRunPeriod(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.RunPeriod, "run-period", "6M", "effective run period after optimization")
}

func bindListen(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.Listen, "listen", "", "gRPC listen address of the data server (default :6789)")
}

func bindMaxMsgMB(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.IntVar(&args.MaxMsgMB, "max-msg-mb", 0, "gRPC message size limit of the data server in MiB (default 100)")
}

func bindBatchSize(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.IntVar(&args.BatchSize, "batch-size", 0, "task batch size")
}

func bindRunEvery(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.RunEveryTF, "run-every", "", "interval between runs")
}

func bindSeparate(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.BoolVar(&args.Separate, "separate", false, "backtest each policy separately")
}

func bindBTStrict(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.BoolVar(&args.BTStrict, "bt-strict", false, "enable strict backtest mode")
}
