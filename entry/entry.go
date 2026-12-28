package entry

import (
	"bufio"
	"context"
	_ "embed"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/biz/dataio"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/entry/datadir"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/archive"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banbot/pkg/fsx"
	"github.com/banbox/banbot/runtime"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/web/credential"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
)

// RunBackTest, RunTrade, RunTradeWith and RunDownData are the entry points of an embedding host.
func RunBackTest(opts RunOptions) *errs.Error {
	return runExplicitBackTest(opts)
}

func executeBackTest(outDir string, run func() *errs.Error) (string, *errs.Error) {
	if err := run(); err != nil {
		return "", err
	}
	return outDir, nil
}

func RunTrade(opts RunOptions) *errs.Error {
	return RunTradeWith(opts, nil)
}

func RunTradeWith(opts RunOptions, startup runtime.ShellStartupFunc) *errs.Error {
	return runExplicitTrade(opts, startup)
}

// RunDownData downloads the klines of the configured pairs and timeframes.
func RunDownData(p Process) *errs.Error {
	return runExplicitDownData(p)
}

// RunRepairKlineRanges rebuilds the kline range metadata of the configured pairs from the stored bars.
func RunRepairKlineRanges(p Process, market string, timeFrames []string) *errs.Error {
	return runExplicitRepairKlineRanges(p, market, timeFrames)
}

// RunExportKlines exports klines to CSV files (kline export).
func RunExportKlines(p Process, market string, opts dataio.ExportOptions) *errs.Error {
	return runKlineMaintenance(p, market, func(rt *runtime.Runtime, snap *config.Spec, q *storage.Queries, market *exgmarket.MarketCtx) *errs.Error {
		return dataio.ExportKlines(opts, &dataio.KlineMaintenanceDeps{
			Context: rt.Context(), Queries: q, Symbols: rt.Symbols, Config: snap.View(), Markets: rt.Markets, Market: market,
			Logger: rt.Core.Log(), Location: snap.Location(),
		}, nil)
	})
}

// RunPurgeKlines deletes matching klines (kline purge).
func RunPurgeKlines(p Process, market string, opts dataio.PurgeOptions) *errs.Error {
	return runKlineMaintenance(p, market, func(rt *runtime.Runtime, snap *config.Spec, q *storage.Queries, market *exgmarket.MarketCtx) *errs.Error {
		return dataio.PurgeKlines(opts, &dataio.KlineMaintenanceDeps{
			Context: rt.Context(), Queries: q, Symbols: rt.Symbols, Config: snap.View(), Markets: rt.Markets, Market: market,
			Logger: rt.Core.Log(), Location: snap.Location(),
		})
	})
}

// RunExportAdjFactors exports adjustment factors to CSV files (kline adj-export).
func RunExportAdjFactors(p Process, market string, opts dataio.AdjExportOptions) *errs.Error {
	return runKlineMaintenance(p, market, func(rt *runtime.Runtime, snap *config.Spec, q *storage.Queries, market *exgmarket.MarketCtx) *errs.Error {
		return dataio.ExportAdjFactors(opts, &dataio.KlineMaintenanceDeps{
			Context: rt.Context(), Queries: q, Symbols: rt.Symbols, Config: snap.View(), Markets: rt.Markets, Market: market,
			Logger: rt.Core.Log(), Location: snap.Location(),
		})
	})
}

func runKlineMaintenance(p Process, marketLabel string, run func(*runtime.Runtime, *config.Spec, *storage.Queries, *exgmarket.MarketCtx) *errs.Error) *errs.Error {
	s, snap, err := openExplicitEntrySession(p)
	if err != nil {
		return err
	}
	defer s.close()
	rt, err := s.newRuntime(snap, core.RunModeData, btime.UTCStamp())
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()
	market, err := rt.Markets.Pick("kline maintenance", marketLabel, marketFlagHint)
	if err != nil {
		return err
	}
	q, conn, err := runtimeToolQueries(rt, snap.View(), "kline maintenance", market.Label)
	if err != nil {
		return err
	}
	defer conn.Release()
	return run(rt, snap, q, market)
}

// RunKlineCorrect synchronizes the klines between timeframes (kline correct).
func RunKlineCorrect(p Process, market string, opts series.KlineSyncOptions) *errs.Error {
	return runKlineCorrect(p, market, opts)
}

func runKlineCorrect(p Process, marketLabel string, opts series.KlineSyncOptions) *errs.Error {
	if len(opts.Pairs) == 0 && !opts.Force {
		confirmed, confirmErr := confirmKlineCorrect(context.Background())
		if confirmErr != nil {
			return errs.New(errs.CodeRunTime, confirmErr)
		}
		if !confirmed {
			return nil
		}
		opts.Force = true
	}
	session, snapshot, err := openExplicitEntrySession(p)
	if err != nil {
		return err
	}
	defer session.close()
	rt, err := session.newRuntime(snapshot, core.RunModeData, btime.UTCStamp())
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()
	market, err := rt.Markets.Pick("kline correction", marketLabel, marketFlagHint)
	if err != nil {
		return err
	}
	q, conn, err := rt.Storage.Conn(rt.Context())
	if err != nil {
		return err
	}
	defer conn.Release()
	allSymbols, err := loadStoredKlineSyncSymbols(rt.Context(), q)
	if err != nil {
		return err
	}
	symbols := ormCatalog.NewCatalogWithAllocator(rt.Symbols.SIDAllocator())
	if err := symbols.SetInstruments(allSymbols); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	q = ormCatalog.On(q).WithSeriesCatalog(symbols).WithKlineRuntimeOptions(
		storage.NewKlineRuntimeOptions(rt.Core, snapshot.View(), rt.Clock.TimeMS(), rt.Storage),
	)
	// the stored instruments of the selected market only: the market's venues list them (the catalog above is
	// the stored master, markets bind through rt.Symbols)
	scoped := marketInstrumentsOf(rt.Symbols, market, allSymbols)
	return series.SyncKlineTFsWithDeps(opts, series.KlineSyncDeps{
		Context: rt.Context(), Queries: q, Symbols: scoped, Scoped: true, Logger: rt.Core.Log(), ConfirmAll: confirmKlineCorrect,
		ExchangeFactory: func(_ context.Context, exchange, market string) (banexg.Venue, *errs.Error) {
			return session.identityExchange(rt.Markets, snapshot, exchange, market)
		},
	}, nil)
}

func loadStoredKlineSyncSymbols(ctx context.Context, q *storage.Queries) ([]*orm.Instrument, *errs.Error) {
	exchanges, err := ormCatalog.On(q).ListScopes(ctx)
	if err != nil {
		return nil, errs.New(core.ErrDbReadFail, err)
	}
	items := make([]*orm.Instrument, 0)
	for _, exchange := range exchanges {
		symbols, err := ormCatalog.On(q).ListInstruments(ctx, exchange)
		if err != nil {
			return nil, errs.New(core.ErrDbReadFail, err)
		}
		items = append(items, symbols...)
	}
	return items, nil
}

func confirmKlineCorrect(_ context.Context) (bool, error) {
	fmt.Println("KlineCorrect for all symbols would take a long time, input `y` to confirm (y/n):")
	input, err := bufio.NewReader(os.Stdin).ReadString('\n')
	if err != nil {
		return false, err
	}
	return strings.TrimSpace(strings.ToLower(input)) == "y", nil
}

// RunKlineAdjFactors recalculates the adjustment factors of the market's data venue (kline adj-calc).
func RunKlineAdjFactors(p Process, market string, opts series.AdjFactorOptions) *errs.Error {
	return runKlineMaintenance(p, market, func(rt *runtime.Runtime, _ *config.Spec, _ *storage.Queries, market *exgmarket.MarketCtx) *errs.Error {
		return series.CalcAdjFactorsWithExchange(opts, market.DataExchange())
	})
}

// RunVerifyData verifies the stored klines against the series-range metadata (kline verify).
func RunVerifyData(p Process, market string, opts archive.VerifyOptions) *errs.Error {
	return runExplicitVerifyData(p, market, opts)
}

// LoadKLinesToDB loads kline data from the zip or CSV files under in (kline load).
func LoadKLinesToDB(p Process, market, in string) *errs.Error {
	if in == "" {
		return errs.NewMsg(errs.CodeParamRequired, "--in is required")
	}
	session, snapshot, err := openExplicitEntrySession(p)
	if err != nil {
		return err
	}
	defer session.close()
	rt, err := session.newRuntime(snapshot, core.RunModeData, btime.UTCStamp())
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()
	sess, conn, err := runtimeToolQueries(rt, snapshot.View(), "kline zip import", market)
	if err != nil {
		return err
	}
	defer conn.Release()
	pickedMarket, err := rt.Markets.Pick("kline zip import", market, marketFlagHint)
	if err != nil {
		return err
	}
	names, err := fsx.FindPathNames(in, ".zip")
	if err != nil {
		return err
	}
	dirPath := names[0]
	names = names[1:]
	totalNum := len(names) * core.StepTotal
	pBar := cliui.NewPrgBar(totalNum, "load1m")
	deps := &dataio.KlineLoadRuntimeDeps{
		Context: rt.Context(), Queries: sess, Symbols: rt.Symbols, Markets: rt.Markets, Market: pickedMarket,
	}
	for _, name := range names {
		fileInPath := filepath.Join(dirPath, name)
		err = fsx.ReadZipCSVs(fileInPath, pBar, dataio.LoadZipSeries(deps), nil)
		if err != nil {
			return err
		}
	}
	pBar.Close()
	return nil
}

// AggKlineBigs aggregates klines into larger timeframes (kline agg).
func AggKlineBigs(p Process, marketLabel string, opts dataio.AggOptions) *errs.Error {
	session, snapshot, err := openExplicitEntrySession(p)
	if err != nil {
		return err
	}
	defer session.close()
	rt, err := session.newRuntime(snapshot, core.RunModeData, btime.UTCStamp())
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()
	cfg := snapshot.View()
	market, err := rt.Markets.Pick("kline aggregation", marketLabel, marketFlagHint)
	if err != nil {
		return err
	}
	sess, conn, err := runtimeToolQueries(rt, cfg, "kline aggregation", market.Label)
	if err != nil {
		return err
	}
	defer conn.Release()
	var startMS, endMS int64
	if cfg.TimeRange != nil {
		startMS, endMS = cfg.TimeRange.StartMS, cfg.TimeRange.EndMS
	}
	return dataio.AggBigKlines(opts, &dataio.KlineAggRuntimeDeps{
		Context: rt.Context(), Queries: sess, Symbols: rt.Symbols, Markets: rt.Markets, Market: market, StartMS: startMS, EndMS: endMS,
	})
}

// printLogin shows the dashboard login of a new workspace, the only time its password exists in plaintext.
func printLogin(out io.Writer, password, local string) {
	fmt.Fprintf(out, "Dashboard login: user %s, password %s\n"+
		"  Keep it now: it is shown only once, %s holds its bcrypt hash only.\n"+
		"  To change it, set api_server.users[].pwd_hash there (`htpasswd -nBC 12 %s`, copy the text after the colon),\n"+
		"  or replace pwd_hash with pwd: '<12 or more characters>'.\n", datadir.LoginUser, password, local, datadir.LoginUser)
}

// RunInit initializes config.yml/config.local.yml in the data directory.
func RunInit(p Process) *errs.Error {
	dataDir := p.Load.DataDir
	if dataDir == "" {
		dataDir = os.Getenv("BanDataDir")
	}
	if dataDir == "" {
		return errs.NewMsg(errs.CodeParamRequired, "-datadir is required")
	}
	p.Load.DataDir = dataDir
	fmt.Printf("BanDataDir=%s\n", dataDir)
	var sample *datadir.Sample
	registered := strat.SnapshotStrategyFactories()
	if s, ok := datadir.PickSample(func(name string) bool { _, found := registered[name]; return found }); ok {
		sample = &s
	}
	fresh := !fsx.Exists(filepath.Join(dataDir, "config.yml")) && !fsx.Exists(filepath.Join(dataDir, "config.local.yml"))
	var password, hash string
	if fresh {
		password = credential.GeneratePassword()
		var hashErr error
		if hash, hashErr = credential.HashPassword(password); hashErr != nil {
			return errs.New(errs.CodeRunTime, hashErr)
		}
	}
	err := datadir.InitDataDirWith(dataDir, sample, hash)
	// printed as soon as the file holds the hash, and only to the terminal: the password is never logged
	if local := filepath.Join(dataDir, "config.local.yml"); fresh && fsx.Exists(local) {
		printLogin(os.Stdout, password, local)
	}
	if err != nil {
		return err
	}
	_, err = config.LoadRuntimeSpec(&p.Load)
	if err != nil {
		return err
	}
	log.Info("init done")
	switch {
	case !fresh:
	case sample == nil:
		fmt.Println("No sample strategy is registered in this binary: run_policy is empty, add your own before running.")
	default:
		fmt.Printf("Sample strategy: %s; the new workspace trades on paper (env: dry_run).\n", sample.Name)
	}
	fmt.Printf("Next: set the strategy, pairs and dates in %s\n"+
		"      the default database is QuestDB (install it once with: bot tool install-questdb), or set database.db_type: timescale\n"+
		"      then run: bot backtest --datadir %q  (or the Web UI: bot web --datadir %q)\n"+
		"      paper trading: bot trade --datadir %q; to connect an AI client: bot mcp setup --help\n",
		filepath.Join(dataDir, "config.local.yml"), dataDir, dataDir, dataDir)
	return nil
}
