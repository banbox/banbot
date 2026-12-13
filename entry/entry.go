package entry

import (
	"bufio"
	"context"
	_ "embed"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/tools/dataio"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/entry/datadir"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/fsx"
	"github.com/banbox/banbot/live"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
)

// RunBackTest, RunTrade, RunTradeWith and RunDownData are the entry points of an embedding host (see bandoc api/entry).
func RunBackTest(args *config.CmdArgs) *errs.Error {
	return runExplicitBackTest(args)
}

func executeBackTest(outDir string, run func() *errs.Error) (string, *errs.Error) {
	if err := run(); err != nil {
		return "", err
	}
	return outDir, nil
}

func RunTrade(args *config.CmdArgs) *errs.Error {
	return RunTradeWith(args, nil)
}

func RunTradeWith(args *config.CmdArgs, startup live.ShellStartupFunc) *errs.Error {
	return runExplicitTrade(args, startup)
}

func RunDownData(args *config.CmdArgs) *errs.Error {
	return runExplicitDownData(args)
}

func RunRepairKlineRanges(args *config.CmdArgs) *errs.Error {
	return runExplicitRepairKlineRanges(args)
}

func runExportData(args *config.CmdArgs) *errs.Error {
	return runKlineMaintenance(args, func(rt *runtime.Runtime, snap *config.Spec, q *storage.Queries, market *exgmarket.MarketCtx) *errs.Error {
		return dataio.ExportKlines(args, &dataio.KlineMaintenanceDeps{
			Context: rt.Context(), Queries: q, Symbols: rt.Symbols, Config: snap.View(), Markets: rt.Markets, Market: market,
			Logger: rt.Core.Log(), Location: snap.Location(),
		}, nil)
	})
}

func runPurgeData(args *config.CmdArgs) *errs.Error {
	return runKlineMaintenance(args, func(rt *runtime.Runtime, snap *config.Spec, q *storage.Queries, market *exgmarket.MarketCtx) *errs.Error {
		return dataio.PurgeKlines(args, &dataio.KlineMaintenanceDeps{
			Context: rt.Context(), Queries: q, Symbols: rt.Symbols, Config: snap.View(), Markets: rt.Markets, Market: market,
			Logger: rt.Core.Log(), Location: snap.Location(),
		})
	})
}

func runExportAdjFactors(args *config.CmdArgs) *errs.Error {
	return runKlineMaintenance(args, func(rt *runtime.Runtime, snap *config.Spec, q *storage.Queries, market *exgmarket.MarketCtx) *errs.Error {
		return dataio.ExportAdjFactors(args, &dataio.KlineMaintenanceDeps{
			Context: rt.Context(), Queries: q, Symbols: rt.Symbols, Config: snap.View(), Markets: rt.Markets, Market: market,
			Logger: rt.Core.Log(), Location: snap.Location(),
		})
	})
}

func runKlineMaintenance(args *config.CmdArgs, run func(*runtime.Runtime, *config.Spec, *storage.Queries, *exgmarket.MarketCtx) *errs.Error) *errs.Error {
	s, snap, err := openExplicitEntrySession(args)
	if err != nil {
		return err
	}
	defer s.close()
	rt, err := s.newRuntime(snap, core.RunModeData, btime.UTCStamp())
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()
	market, err := rt.Markets.Pick("kline maintenance", args.Market, marketFlagHint)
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

func RunKlineCorrect(args *config.CmdArgs) *errs.Error {
	return runKlineCorrect(args)
}

func runKlineCorrect(args *config.CmdArgs) *errs.Error {
	if args == nil {
		return errs.NewMsg(core.ErrBadConfig, "kline sync arguments are required")
	}
	syncArgs := args
	if len(args.Pairs) == 0 && !args.Force {
		confirmed, confirmErr := confirmKlineCorrect(context.Background())
		if confirmErr != nil {
			return errs.New(errs.CodeRunTime, confirmErr)
		}
		if !confirmed {
			return nil
		}
		copyArgs := *args
		copyArgs.Force = true
		syncArgs = &copyArgs
	}
	session, snapshot, err := openExplicitEntrySession(args)
	if err != nil {
		return err
	}
	defer session.close()
	rt, err := session.newRuntime(snapshot, core.RunModeData, btime.UTCStamp())
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()
	market, err := rt.Markets.Pick("kline correction", args.Market, marketFlagHint)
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
	return series.SyncKlineTFsWithDeps(syncArgs, series.KlineSyncDeps{
		Context: rt.Context(), Queries: q, Symbols: scoped, Scoped: true, Logger: rt.Core.Log(), ConfirmAll: confirmKlineCorrect,
		ExchangeFactory: func(_ context.Context, exchange, market string) (banexg.BanExchange, *errs.Error) {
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

func RunKlineAdjFactors(args *config.CmdArgs) *errs.Error {
	return runKlineAdjFactors(args)
}

func runKlineAdjFactors(args *config.CmdArgs) *errs.Error {
	return runKlineMaintenance(args, func(rt *runtime.Runtime, _ *config.Spec, _ *storage.Queries, market *exgmarket.MarketCtx) *errs.Error {
		return series.CalcAdjFactorsWithExchange(args, market.DataExchange())
	})
}

func RunVerifyData(args *config.CmdArgs) *errs.Error {
	return runExplicitVerifyData(args)
}

func LoadKLinesToDB(args *config.CmdArgs) *errs.Error {
	return loadKLinesToDB(args)
}

func loadKLinesToDB(args *config.CmdArgs) *errs.Error {
	if args == nil || args.InPath == "" {
		return errs.NewMsg(errs.CodeParamRequired, "--in is required")
	}
	session, snapshot, err := openExplicitEntrySession(args)
	if err != nil {
		return err
	}
	defer session.close()
	rt, err := session.newRuntime(snapshot, core.RunModeData, btime.UTCStamp())
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()
	sess, conn, err := runtimeToolQueries(rt, snapshot.View(), "kline zip import", args.Market)
	if err != nil {
		return err
	}
	defer conn.Release()
	market, err := rt.Markets.Pick("kline zip import", args.Market, marketFlagHint)
	if err != nil {
		return err
	}
	names, err := fsx.FindPathNames(args.InPath, ".zip")
	if err != nil {
		return err
	}
	dirPath := names[0]
	names = names[1:]
	totalNum := len(names) * core.StepTotal
	pBar := cliui.NewPrgBar(totalNum, "load1m")
	deps := &dataio.KlineLoadRuntimeDeps{
		Context: rt.Context(), Queries: sess, Symbols: rt.Symbols, Markets: rt.Markets, Market: market,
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

func AggKlineBigs(args *config.CmdArgs) *errs.Error {
	return aggKlineBigs(args)
}

func aggKlineBigs(args *config.CmdArgs) *errs.Error {
	session, snapshot, err := openExplicitEntrySession(args)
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
	market, err := rt.Markets.Pick("kline aggregation", args.Market, marketFlagHint)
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
	return dataio.AggBigKlines(args, &dataio.KlineAggRuntimeDeps{
		Context: rt.Context(), Queries: sess, Symbols: rt.Symbols, Markets: rt.Markets, Market: market, StartMS: startMS, EndMS: endMS,
	})
}

func runInit(args *config.CmdArgs) *errs.Error {
	if args == nil {
		return errs.NewMsg(errs.CodeParamRequired, "command arguments are required")
	}
	dataDir := args.DataDir
	if dataDir == "" {
		dataDir = os.Getenv("BanDataDir")
	}
	if dataDir == "" {
		return errs.NewMsg(errs.CodeParamRequired, "-datadir is required")
	}
	args.DataDir = dataDir
	fmt.Printf("BanDataDir=%s\n", dataDir)
	err := datadir.InitDataDirAt(dataDir)
	if err != nil {
		return err
	}
	_, err = config.LoadRuntimeSpec(args)
	if err != nil {
		return err
	}
	log.Info("init done")
	return nil
}

func runDataExport(args *config.CmdArgs) *errs.Error {
	return runExplicitDataExport(args)
}

func runDataImport(args *config.CmdArgs) *errs.Error {
	return runExplicitDataImport(args)
}
