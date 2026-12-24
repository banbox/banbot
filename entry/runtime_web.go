package entry

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banbot/pkg/sysx"
	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	dataspider "github.com/banbox/banbot/data/spider"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/archive"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/web/dev"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5/pgxpool"
)

// BacktestArgsParser parses the stored command line of a queued back-test (the `backtest` command's flags) into
// the typed run. The command-line layer supplies it; nil keeps every back-test a child process.
type BacktestArgsParser func(argv []string) (BacktestTask, error)

// BacktestTask is a parsed back-test command line: the run options and the factor execution mode ("" = none).
type BacktestTask struct {
	Options RunOptions
	Mode    string
}

// NewDevWebServer is the dev.ServerFactory of the Web workbench; parse lets its in-process executor read the
// queued back-test tasks.
func NewDevWebServer(root *Root, parse BacktestArgsParser) dev.ServerFactory {
	return func(args *dev.CmdArgs) (*dev.DevServer, func(), error) {
		return newDevRuntimeServer(root, args, true, parse)
	}
}

// NewDevMCPServer is the dev.ServerFactory of the MCP research server: no setup server, no in-process executor.
func NewDevMCPServer(root *Root) dev.ServerFactory {
	return func(args *dev.CmdArgs) (*dev.DevServer, func(), error) {
		return newDevRuntimeServer(root, args, false, nil)
	}
}

func newDevRuntimeServer(root *Root, args *dev.CmdArgs, allowSetup bool, parse BacktestArgsParser) (*dev.DevServer, func(), error) {
	if args == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "web arguments are required")
	}
	process := Process{
		Root: root,
		Load: config.LoadOptions{DataDir: config.ResolveDataDir(args.DataDir), TimeZone: args.TimeZone,
			Configs: args.Configs, ConfigData: args.ConfigData, Env: config.EnvForCommand(args.NoEnvExpand).TolerateMissing()},
		Log: config.LogOptions{File: args.LogFile, Level: args.LogLevel},
	}
	if process.Load.DataDir == "" {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "-datadir or env BanDataDir is required")
	}
	if args.EnvExpand {
		process.RequestEnv = config.EnvExpandAll()
	}
	process.root() // one Root for every stage of the server (a nil root gets a private one)
	fallback := config.NewSpecWithDirs(nil, process.Load.DataDir, os.Getenv("BanStratDir"))
	process.Load.Configs = configPathsForSnapshot(fallback, args.Configs)
	setup := func(snapshot *config.Spec, session *explicitEntrySession, reason string) (*dev.DevServer, func(), error) {
		if allowSetup {
			return newSetupDevWebServer(process, snapshot, session, reason)
		}
		if session != nil {
			session.close()
		}
		return nil, nil, errors.New("MCP research runtime is unavailable: " + reason)
	}
	spec, err := process.loadSpec()
	if err == nil {
		config.LogStoredWarnings("workbench configuration", spec.Warnings())
	}
	if err != nil {
		warnSetupOnly("configuration is invalid", err)
		if !allowSetup {
			return nil, nil, errors.New("MCP research configuration is invalid: " + setupReason(err))
		}
		if len(process.Load.Configs) == 0 && process.Load.ConfigData == "" {
			_, baseErr := os.Stat(filepath.Join(fallback.DataDir(), "config.yml"))
			_, localErr := os.Stat(filepath.Join(fallback.DataDir(), "config.local.yml"))
			if os.IsNotExist(baseErr) && os.IsNotExist(localErr) {
				fallback = config.NewSpecWithDirs(&config.Config{}, fallback.DataDir(), fallback.StrategyDir())
			}
		}
		return newSetupDevWebServer(process, fallback, nil, setupReason(err))
	}
	session, snapshot, err := openExplicitEntrySessionFromSpec(process, spec)
	if err != nil {
		warnSetupOnly("storage could not be opened", err)
		snapshot, snapshotErr := spec.ForRuntime()
		if snapshotErr != nil {
			snapshot = config.NewSpecWithDirs(spec.View(), fallback.DataDir(), fallback.StrategyDir(), spec.Location())
		}
		return setup(snapshot, nil, setupReason(err))
	}
	if args.StrategyDir != "" {
		snapshot = config.NewSpecWithDirs(snapshot.View(), snapshot.DataDir(), args.StrategyDir, snapshot.Location())
	}
	if err := persistDockerWebConfig(snapshot, args); err != nil {
		session.close()
		return nil, nil, err
	}
	rt, err := session.newRuntime(snapshot, core.RunModeData, btime.UTCStamp())
	if err != nil && !session.netDisable {
		// An unreachable exchange (blocked region, no proxy) must not take the whole workbench down: stored data,
		// reports and back-tests need only the stored instrument master. Retry offline and say so.
		first := err
		session.netDisable = true
		var retryErr *errs.Error
		if rt, retryErr = session.newRuntime(snapshot, core.RunModeData, btime.UTCStamp()); retryErr == nil {
			err = nil
			fmt.Fprintf(os.Stderr, "WARN web: exchange unreachable, running OFFLINE on the stored instrument master (downloads and live data are unavailable; set venues.<id>.proxy or fix the network, then restart): %s\n", firstLine(first.Error()))
		} else {
			session.netDisable = false
			fmt.Fprintf(os.Stderr, "WARN web: offline retry failed too: %s\n", firstLine(retryErr.Error()))
		}
	}
	if err != nil {
		warnSetupOnly("runtime could not start", err)
		return setup(snapshot, session, setupReason(err))
	}
	// the instrument master of the venues is loaded by the runtime's start-up sync (newRuntime)
	exchangeFor := dataspider.SpiderExchangeFactory(func(name, market string) (banexg.Venue, *errs.Error) {
		return session.identityExchange(rt.Markets, snapshot, name, market)
	})
	preflight, inspect := devPreflights(currentBuild())
	executor, closeExecutor := newBacktestExecutor(process.Root, snapshot, session.logger, parse)
	server, err := dev.NewDevServer(dev.DevDeps{
		BacktestExecutor:  executor,
		RequestEnv:        process.RequestEnv,
		Data:              rt.BizDeps().DataDeps(),
		ConfigPaths:       process.Load.Configs,
		SetupArgs:         &process.Load,
		Scripts:           process.Root.Scripts(),
		Maintenance:       devMaintenanceRunner(exchangeFor),
		BacktestPreflight: preflight,
		InspectBacktest:   inspect,
		DeploymentConfig:  session.runSpec,
		InspectPaper:      inspectManagedPaper(rt.BizDeps().DataDeps()),
	})
	if err != nil {
		closeExecutor()
		rt.Shutdown()
		session.close()
		return nil, nil, err
	}
	cleanup := func() {
		server.Stop()
		server.Join()
		closeExecutor()
		rt.Shutdown()
		session.close()
	}
	return server, cleanup, nil
}

// warnSetupOnly tells the console why the workbench fell back to setup-only mode. In that mode only the setup
// routes exist, so every other /api/dev route answers 404; without this line the cause would be invisible.
func warnSetupOnly(reason string, err error) {
	cause, _, _ := strings.Cut(err.Error(), "\n") // the first line; the rest is the stack
	fmt.Fprintf(os.Stderr, "WARN web: %s, starting in setup-only mode (only the setup pages work, other /api/dev routes return 404): %s\n", reason, cause)
}

func newSetupDevWebServer(process Process, snapshot *config.Spec, session *explicitEntrySession, reason string) (*dev.DevServer, func(), error) {
	env := &rtenv.Env{Config: snapshot}
	var cleanup func()
	if session != nil {
		env.Storage = session.storage
		cleanup = session.close
	}
	deps := &data.RuntimeDeps{Env: env}
	if err := os.MkdirAll(snapshot.DataDir(), 0755); err != nil {
		if cleanup != nil {
			cleanup()
		}
		return nil, nil, err
	}
	server, err := dev.NewDevServer(dev.DevDeps{Data: deps, ConfigPaths: process.Load.Configs, SetupOnly: true, SetupReason: reason, SetupArgs: &process.Load, Scripts: process.Root.Scripts(), RequestEnv: process.RequestEnv})
	if err != nil {
		if cleanup != nil {
			cleanup()
		}
		return nil, nil, err
	}
	return server, cleanup, nil
}

func configPathsForSnapshot(snapshot *config.Spec, paths []string) []string {
	result := make([]string, 0, len(paths))
	for _, path := range paths {
		path = snapshot.ParsePath(path)
		if abs, err := filepath.Abs(path); err == nil && path != "" {
			path = abs
		}
		result = append(result, path)
	}
	return result
}

func devMaintenanceRunner(exchangeFor dataspider.SpiderExchangeFactory) dev.DataToolsRunner {
	return func(ctx context.Context, deps *data.RuntimeDeps, args *dev.DataToolsArgs, pb *cliui.StagedPrg) *errs.Error {
		q, conn, err := runtimeWebQueriesFor(ctx, deps)
		if err != nil {
			return err
		}
		defer conn.Release()
		syncOpts := series.KlineSyncOptions{Pairs: args.Pairs, Force: true}
		switch args.Action {
		case "download":
			exs := make(map[int32]*orm.Instrument)
			for _, pair := range args.Pairs {
				item, itemErr := deps.Symbols.ResolveExchange(args.Exg, pair)
				if itemErr != nil {
					return itemErr
				}
				exs[item.ID] = item
			}
			args.ReportMaintenanceStage(dev.MaintenanceDownloading)
			options := klineOptionsFor(deps)
			options.DownloadContext = ctx
			options.OnWriteRecords = args.AddMaintenanceRecords
			for i, tf := range args.Periods {
				if err := ctx.Err(); err != nil {
					return errs.New(errs.CodeRunTime, err)
				}
				update := func(done, total int) {
					if total > 0 {
						fraction := min(1, float64(done)/float64(total))
						pb.SetProgress("downKline", (float64(i)+fraction)/float64(len(args.Periods)))
					}
				}
				if err := download.BulkDownOHLCVWithOptions(args.Exg, exs, tf, args.StartMs, args.EndMs, 0, update, options); err != nil {
					return err
				}
				update(1, 1)
			}
			return nil
		case "export":
			args.ReportMaintenanceStage(dev.MaintenanceExporting)
			file, fileErr := os.CreateTemp("", "banbot_web_export_*.yml")
			if fileErr != nil {
				return errs.New(errs.CodeIOWriteFail, fileErr)
			}
			defer os.Remove(file.Name())
			if _, fileErr = file.WriteString(args.Config); fileErr != nil {
				_ = file.Close()
				return errs.New(errs.CodeIOWriteFail, fileErr)
			}
			if fileErr = file.Close(); fileErr != nil {
				return errs.New(errs.CodeIOWriteFail, fileErr)
			}
			return archive.ExportKDataWithDeps(file.Name(), args.Folder, args.Concurrency, transferDepsFor(ctx, deps), pb)
		case "import":
			transfer := transferDepsFor(ctx, deps)
			transfer.KlineOptions.OnWriteRecords = args.AddMaintenanceRecords
			transfer.OnImportStage = func(stage string) {
				switch stage {
				case archive.ImportStageKline:
					args.ReportMaintenanceStage(dev.MaintenanceImporting)
				case archive.ImportStageRange:
					args.ReportMaintenanceStage(dev.MaintenanceUpdatingRanges)
				}
			}
			return archive.ImportDataWithDeps(args.Folder, args.Concurrency, transfer, pb)
		case "purge":
			exs := make([]*orm.Instrument, 0, len(args.Pairs))
			for _, pair := range args.Pairs {
				item, itemErr := deps.Symbols.ResolveExchange(args.Exg, pair)
				if itemErr != nil {
					return itemErr
				}
				exs = append(exs, item)
			}
			return download.On(q).DelKData(ctx, exs, args.Periods, 0, 0)
		case "correct":
			all := make([]*orm.Instrument, 0)
			exchanges, listErr := catalog.On(q).ListScopes(ctx)
			if listErr != nil {
				return errs.New(errs.CodeRunTime, listErr)
			}
			for _, name := range exchanges {
				items, listErr := catalog.On(q).ListInstruments(ctx, name)
				if listErr != nil {
					return errs.New(errs.CodeRunTime, listErr)
				}
				all = append(all, items...)
			}
			// the web request names a market (dataFor): correct exactly its instruments
			market := scopedMarketOf(deps)
			scoped := market != nil
			if scoped {
				all = marketInstrumentsOf(deps.Symbols, market, all)
			}
			return series.SyncKlineTFsWithDeps(syncOpts, series.KlineSyncDeps{Context: ctx, Queries: q, Symbols: all, Scoped: scoped, Logger: deps.Core.Log(), ConfirmAll: func(context.Context) (bool, error) { return true, nil }, ExchangeFactory: func(_ context.Context, name, market string) (banexg.Venue, *errs.Error) {
				return exchangeFor(name, market)
			}}, pb)
		}
		return errs.NewMsg(errs.CodeParamInvalid, "invalid data tool action")
	}
}

// scopedMarketOf is the market a scoped dependency view serves (data.RuntimeDeps.ForMarket): the market whose
// data venue is the view's exchange, else the runtime's only market. nil = an unscoped view of several markets.
func scopedMarketOf(deps *data.RuntimeDeps) *exgmarket.MarketCtx {
	if deps == nil {
		return nil
	}
	if deps.Exchange != nil {
		for _, market := range deps.Markets.List() {
			if market.DataExchange() == deps.Exchange {
				return market
			}
		}
	}
	if deps.Markets.Len() == 1 {
		return deps.Markets.First()
	}
	return nil
}

// marketInstrumentsOf keeps the instruments of items that belong to the market.
func marketInstrumentsOf(symbols *catalog.Catalog, market *exgmarket.MarketCtx, items []*orm.Instrument) []*orm.Instrument {
	res := make([]*orm.Instrument, 0, len(items))
	for _, item := range items {
		if symbols.InMarket(item, market) {
			res = append(res, item)
		}
	}
	return res
}

func runtimeWebQueriesFor(ctx context.Context, deps *data.RuntimeDeps) (*storage.Queries, *pgxpool.Conn, *errs.Error) {
	if deps == nil || deps.Storage == nil || deps.Symbols == nil || deps.Core == nil || deps.Clock == nil || deps.Config == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "complete web maintenance dependencies are required")
	}
	q, conn, err := deps.Storage.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	// the view the dev server scoped to the requested market; an unscoped view answers for the runtime's only
	// market (a query session reads venue metadata from one session)
	exchange := deps.Exchange
	if exchange == nil && deps.Markets.Len() == 1 {
		exchange = deps.Markets.First().DataExchange()
	}
	return catalog.On(q).WithSeriesCatalog(deps.Symbols).WithExchange(exchange).WithKlineRuntimeOptions(klineOptionsFor(deps)), conn, nil
}

func klineOptionsFor(deps *data.RuntimeDeps) storage.KlineRuntimeOptions {
	return storage.NewKlineRuntimeOptions(deps.Core, deps.Config.View(), deps.Clock.TimeMS(), deps.Storage)
}

func transferDepsFor(ctx context.Context, deps *data.RuntimeDeps) archive.KDataTransferDeps {
	options := klineOptionsFor(deps)
	return archive.KDataTransferDeps{
		Context:      ctx,
		Storage:      deps.Storage,
		Symbols:      deps.Symbols,
		Logger:       deps.Core.Log(),
		KlineOptions: &options,
	}
}

func persistDockerWebConfig(snapshot *config.Spec, args *dev.CmdArgs) *errs.Error {
	if !sysx.IsDocker() || (len(args.Configs) == 0 && args.ConfigData == "") {
		return nil
	}
	paths := make([]string, 0, len(args.Configs)+2)
	localPath := filepath.Join(snapshot.DataDir(), "config.local.yml")
	if _, err := os.Stat(localPath); err == nil {
		paths = append(paths, localPath)
	}
	if args.ConfigData != "" {
		file, err := os.CreateTemp("", "banbot_web_config_*.yml")
		if err != nil {
			return errs.New(errs.CodeIOWriteFail, err)
		}
		if _, err = file.WriteString(args.ConfigData); err != nil {
			_ = file.Close()
			_ = os.Remove(file.Name())
			return errs.New(errs.CodeIOWriteFail, err)
		}
		_ = file.Close()
		defer os.Remove(file.Name())
		paths = append(paths, file.Name())
	}
	for _, path := range args.Configs {
		paths = append(paths, snapshot.ParsePath(path))
	}
	content, err := config.MergeConfigPaths(paths)
	if err != nil {
		return errs.New(errs.CodeIOReadFail, err)
	}
	if err := os.WriteFile(localPath, []byte(content), 0644); err != nil {
		return errs.New(errs.CodeIOWriteFail, err)
	}
	return nil
}
