package entry

import (
	"context"
	"fmt"
	"strings"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/archive"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

// RunDataExport exports the data selected by the last --config file into protobuf files under out.
func RunDataExport(p Process, out string, concur int) *errs.Error {
	if len(p.Load.Configs) == 0 {
		return errs.NewMsg(errs.CodeParamRequired, "-config is required")
	}
	if out == "" {
		return errs.NewMsg(errs.CodeParamRequired, "-out is required")
	}
	configPath := p.Load.Configs[len(p.Load.Configs)-1]
	p.Load.Configs = p.Load.Configs[:len(p.Load.Configs)-1]
	session, snapshot, err := openExplicitEntrySession(p)
	if err != nil {
		return err
	}
	defer session.close()
	rt, err := session.newStorageRuntime(snapshot, core.RunModeData, btime.UTCStamp())
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()
	q, conn, err := rt.Storage.Conn(rt.Context())
	if err != nil {
		return err
	}
	defer conn.Release()
	symbols, err := loadDataTransferSymbols(rt.Context(), q, rt.Symbols.SIDAllocator())
	if err != nil {
		return err
	}
	options := storage.NewKlineRuntimeOptions(rt.Core, snapshot.View(), rt.Clock.TimeMS(), rt.Storage)
	return archive.ExportKDataWithDeps(snapshot.ParsePath(configPath), out, concur,
		archive.KDataTransferDeps{Context: rt.Context(), Storage: rt.Storage, Symbols: symbols, Logger: rt.Core.Log(), KlineOptions: &options}, nil)
}

// RunDataImport imports the protobuf files under in into the database.
func RunDataImport(p Process, in string, concur int) *errs.Error {
	if in == "" {
		return errs.NewMsg(errs.CodeParamRequired, "-in is required")
	}
	session, snapshot, err := openExplicitEntrySession(p)
	if err != nil {
		return err
	}
	defer session.close()
	rt, err := session.newStorageRuntime(snapshot, core.RunModeData, btime.UTCStamp())
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()
	q, conn, err := rt.Storage.Conn(rt.Context())
	if err != nil {
		return err
	}
	defer conn.Release()
	symbols, err := loadDataTransferSymbols(rt.Context(), q, rt.Symbols.SIDAllocator())
	if err != nil {
		return err
	}
	options := storage.NewKlineRuntimeOptions(rt.Core, snapshot.View(), rt.Clock.TimeMS(), rt.Storage)
	return archive.ImportDataWithDeps(in, concur,
		archive.KDataTransferDeps{Context: rt.Context(), Storage: rt.Storage, Symbols: symbols, Logger: rt.Core.Log(), KlineOptions: &options}, nil)
}

func loadDataTransferSymbols(ctx context.Context, q *storage.Queries, allocator *catalog.SIDAllocator) (*catalog.Catalog, *errs.Error) {
	items, err := loadStoredKlineSyncSymbols(ctx, q)
	if err != nil {
		return nil, err
	}
	symbols := catalog.NewCatalogWithAllocator(allocator)
	if err := symbols.SetInstruments(items); err != nil {
		return nil, errs.New(core.ErrBadConfig, err)
	}
	return symbols, nil
}

func runExplicitRepairKlineRanges(p Process, marketLabel string, timeFrames []string) *errs.Error {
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

	market, err := rt.Markets.Pick("kline range repair", marketLabel, marketFlagHint)
	if err != nil {
		return err
	}
	cfg := snapshot.View()
	pairs, dynamic := cfg.StaticPairs()
	if dynamic || len(pairs) == 0 {
		return errs.NewMsg(errs.CodeParamInvalid, "kline repair-ranges requires explicit pairs")
	}
	// newRuntime synced the markets and resolved the configured names (Runtime.SyncMarkets)
	pairs, _ = rt.Config.View().StaticPairs()
	exsList := make(map[int32]*orm.Instrument, len(pairs))
	for _, pair := range pairs {
		// the pair is looked up in the selected market only: the same symbol of another market stays untouched
		exs, symbolErr := rt.Symbols.ResolveIn(market, pair)
		if symbolErr != nil {
			return symbolErr
		}
		exsList[exs.ID] = exs
	}
	sess, conn, err := rt.Storage.Conn(rt.Context())
	if err != nil {
		return err
	}
	defer conn.Release()
	var startMS, endMS int64
	if cfg.TimeRange != nil {
		startMS, endMS = cfg.TimeRange.StartMS, cfg.TimeRange.EndMS
	}
	return download.RepairKlineRangesWithQueries(rt.Context(), sess, exsList, timeFrames, startMS, endMS)
}

func runExplicitVerifyData(p Process, marketLabel string, opts archive.VerifyOptions) *errs.Error {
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

	market, err := rt.Markets.Pick("kline verify", marketLabel, marketFlagHint)
	if err != nil {
		return err
	}
	sess, conn, err := rt.Storage.Conn(rt.Context())
	if err != nil {
		return err
	}
	defer conn.Release()
	sess = catalog.On(sess).WithSeriesCatalog(rt.Symbols)
	// the stored master of the venues of the selected market
	venues := venueIDsOf([]*exgmarket.MarketCtx{market})
	for _, venue := range venues {
		if err := catalog.On(sess).LoadVenue(rt.Context(), venue); err != nil {
			return err
		}
	}
	// a symbol is looked up in the selected market only
	verifyOpts := opts
	verifyOpts.Pairs = make([]string, 0, len(opts.Pairs))
	for _, pair := range opts.Pairs {
		if !strings.HasPrefix(pair, "sid:") {
			ins, resolveErr := rt.Symbols.ResolveIn(market, pair)
			if resolveErr != nil {
				return resolveErr
			}
			pair = fmt.Sprintf("sid:%d", ins.ID)
		}
		verifyOpts.Pairs = append(verifyOpts.Pairs, pair)
	}
	vArgs, err := archive.ParseVerifyArgsWithSymbolState(verifyOpts, rt.Symbols, "", "")
	if err != nil {
		return err
	}
	for _, sid := range vArgs.Sids {
		if !rt.Symbols.InMarket(rt.Symbols.BySID(sid), market) {
			return errs.NewMsg(errs.CodeParamInvalid, "sid %d is not an instrument of market %s", sid, market.Label)
		}
	}
	if len(vArgs.Sids) == 0 {
		// no pair named: verify the instruments of the selected market only, never every stored series
		for sid := range rt.Symbols.ListMarket(market) {
			vArgs.Sids = append(vArgs.Sids, sid)
		}
		if len(vArgs.Sids) == 0 {
			return errs.NewMsg(errs.CodeRunTime, "market %s has no instruments to verify", market.Label)
		}
	}
	results, err := archive.VerifyDataRangesWithQueries(rt.Context(), sess, rt.Symbols, vArgs)
	if err != nil {
		return err
	}
	archive.PrintVerifyResultsWithLocation(results, snapshot.Location())
	return nil
}
