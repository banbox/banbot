package download

import (
	"context"
	"strings"

	exgvenue "github.com/banbox/banbot/exg/venue"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// EnsureCurSymbolsWithRuntimeConfig registers current markets using the
// caller's immutable Config and Core state. Explicit pair refresh must use this
// entrypoint when market snapshots or contract reloads are configured per run.
func EnsureCurSymbolsWithRuntimeConfig(ctx context.Context, state *catalog.Catalog, exchange banexg.Venue, symbols []string,
	cfg *config.Config, dataDir string, runtimeCore *core.State,
) *errs.Error {
	return EnsureCurSymbolsWithRuntimeConfigRetired(ctx, state, exchange, symbols, cfg, dataDir, runtimeCore, false)
}

// EnsureCurSymbolsWithRuntimeConfigRetired is EnsureCurSymbolsWithRuntimeConfig for factor Weights backtests:
// with allowRetired, symbols missing from the current market table are resolved from the stored catalog when
// RetiredSymbolReplayable holds (see there). Every other caller keeps the strict behaviour.
func EnsureCurSymbolsWithRuntimeConfigRetired(ctx context.Context, state *catalog.Catalog, exchange banexg.Venue, symbols []string,
	cfg *config.Config, dataDir string, runtimeCore *core.State, allowRetired bool,
) *errs.Error {
	if state == nil {
		return errs.NewMsg(core.ErrRunTime, "runtime symbol state is required")
	}
	if exchange == nil {
		return errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	exInfo := exchange.Info()
	if exInfo == nil {
		return errs.NewMsg(core.ErrBadConfig, "exchange info is required")
	}
	return ensureCurSymbolsWithRuntimeConfig(ctx, state, exchange, exInfo.ID, symbols,
		cfg, dataDir, runtimeCore, allowRetired, nil)
}

// EnsureCurSymbolsSkippingUnavailable is EnsureCurSymbolsWithRuntimeConfigRetired(allowRetired=true) for factor Weights
// backtests with the PIT rule for pool members that have no data in this run: a symbol missing from the exchange's
// market table whose catalog identity is known but whose stored kline ranges do not overlap the backtest window (it
// delisted before the window, or lists after it) is not an error; it is left out of the registration and returned in
// skipped (the caller drops it from the pool). Symbols the catalog does not know still fail with ErrInvalidSymbol, and
// so does a pool in which no member is available at all. Pools whose members all have data behave exactly as before.
func EnsureCurSymbolsSkippingUnavailable(ctx context.Context, state *catalog.Catalog, exchange banexg.Venue, symbols []string,
	cfg *config.Config, dataDir string, runtimeCore *core.State,
) (skipped []SkippedPair, err *errs.Error) {
	if state == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime symbol state is required")
	}
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	exInfo := exchange.Info()
	if exInfo == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "exchange info is required")
	}
	err = ensureCurSymbolsWithRuntimeConfig(ctx, state, exchange, exInfo.ID, symbols,
		cfg, dataDir, runtimeCore, true, &skipped)
	return skipped, err
}

// SkippedPair is a pool member left out of a run because it has no stored data inside the window (run.json skipped_pairs).
type SkippedPair struct {
	Symbol string `json:"symbol"`
	// Reason: data_ends_before_window (retired / data stops before the window starts), data_starts_after_window (lists after
	// the window ends) or no_stored_data.
	Reason string `json:"reason"`
	// Pair is set for a statarb pair skipped because one of its legs is unavailable (Reason "leg_unavailable", Symbol is
	// that leg, Pair is "Y/X" as the strategy names it); empty for pool-level entries.
	Pair string `json:"pair,omitempty"`
}

// retiredWindowReason says why a catalog-known symbol has no stored data inside cfg.TimeRange.
func retiredWindowReason(ctx context.Context, state *catalog.Catalog, exchangeName, symbol string, cfg *config.Config) string {
	item := state.ResolveVenue(exchangeName, symbol)
	if item == nil {
		var err error
		if item, err = catalogSymbolLookup(ctx, state, exchangeName, symbol); err != nil || item == nil {
			return "no_stored_data"
		}
	}
	var lo, hi int64
	for _, tf := range retiredRangeTimeFrames {
		a, b, err := klineRangeLookup(ctx, state, item.ID, tf)
		if err != nil || b <= 0 {
			continue
		}
		if lo == 0 || a < lo {
			lo = a
		}
		hi = max(hi, b)
	}
	switch {
	case hi <= 0:
		return "no_stored_data"
	case hi < cfg.TimeRange.StartMS:
		return "data_ends_before_window"
	case cfg.TimeRange.EndMS > 0 && lo >= cfg.TimeRange.EndMS:
		return "data_starts_after_window"
	}
	return "no_stored_data"
}

// resolveEnsureList turns the requested symbols into the identities to register: markets of the exchange's current
// table, stored identities of retired symbols (allowRetired), and, when skipped is given, retired symbols the catalog
// knows but that have no stored data inside the window are left out and appended to *skipped (a pool in which every
// symbol is unavailable is an ErrInvalidSymbol).
func resolveEnsureList(ctx context.Context, state *catalog.Catalog, exInfo *banexg.ExgInfo, marMap banexg.MarketMap, exchangeName string, symbols []string,
	cfg *config.Config, allowRetired bool, skipped *[]SkippedPair,
) ([]*orm.Instrument, *errs.Error) {
	exsList := make([]*orm.Instrument, 0, len(symbols))
	for _, symbol := range symbols {
		mar, ok := marMap[symbol]
		if !ok {
			// Factor Weights backtests may pin instruments the exchange no longer lists (delisted perpetuals dropped
			// from the current market table) when the catalog has their history inside the backtest window.
			var stored *orm.Instrument
			known := false
			if allowRetired {
				var storedErr *errs.Error
				stored, known, storedErr = storedRetiredLookup(ctx, state, exchangeName, symbol, cfg)
				if storedErr != nil {
					return nil, storedErr
				}
			}
			if stored == nil && known && skipped != nil {
				*skipped = append(*skipped, SkippedPair{Symbol: symbol, Reason: retiredWindowReason(ctx, state, exchangeName, symbol, cfg)}) // known to the catalog, no stored data in this window: unavailable, not an error
				continue
			}
			if stored == nil {
				return nil, errs.NewMsg(core.ErrInvalidSymbol, "symbol %s not found in the exchange market table (symbols removed from the exchange are only supported by factor Weights backtests with stored data inside the time range)", symbol)
			}
			exsList = append(exsList, stored)
			continue
		}
		ins, insErr := orm.NewInstrument(exchangeName, exInfo, mar)
		if insErr != nil {
			return nil, errs.New(core.ErrInvalidSymbol, insErr)
		}
		exsList = append(exsList, ins)
	}
	if skipped != nil && len(symbols) > 0 && len(*skipped) == len(symbols) {
		names := make([]string, len(*skipped))
		for i, sp := range *skipped {
			names[i] = sp.Symbol
		}
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "no pool member has stored data inside the backtest window (unavailable: %s)", strings.Join(names, ","))
	}
	return exsList, nil
}

func ensureCurSymbolsWithRuntimeConfig(ctx context.Context, state *catalog.Catalog, exchange banexg.Venue, exchangeName string,
	symbols []string, cfg *config.Config, dataDir string, runtimeCore *core.State, allowRetired bool, skipped *[]SkippedPair,
) *errs.Error {
	if state == nil {
		return errs.NewMsg(core.ErrBadConfig, "symbol state is required")
	}
	if exchange == nil {
		return errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	if cfg == nil {
		cfg = &config.Config{}
	}
	load := catalog.MarketLoad{Config: cfg, DataDir: dataDir, Core: runtimeCore, Ctx: ctx}
	marMap, err := catalog.LoadMarkets(state, exchange, false, load)
	if err != nil {
		return err
	}
	if catalog.UsesStoredMaster(state, exchange, load) {
		// the master is the source: its rows are registered as they are, never rebuilt from the derived table
		stored, resErr := catalog.ResolveStoredMaster(state, exchangeName, symbols)
		if resErr != nil {
			return resErr
		}
		return state.EnsureVenueInstruments(ctx, exchangeName, stored)
	}
	exsList, resErr := resolveEnsureList(ctx, state, exchange.Info(), marMap, exchangeName, symbols, cfg, allowRetired, skipped)
	if resErr != nil {
		return resErr
	}
	return state.EnsureVenueInstruments(ctx, exchangeName, exsList)
}

// catalogSymbolLookup reads one symbol identity from the stored catalog (exsymbol); nil = the catalog does not
// know it. StorageHooks.CatalogSymbolLookup replaces it in tests.
func catalogSymbolLookup(ctx context.Context, state *catalog.Catalog, exchangeName, symbol string) (*orm.Instrument, error) {
	if hook := storage.Attached[catalogHooks](state.Storage()).SymbolLookup; hook != nil {
		return hook(state, exchangeName, symbol)
	}
	q, conn, cerr := state.Conn(ctx)
	if cerr != nil {
		return nil, cerr
	}
	defer conn.Release()
	list, err := catalog.On(q).ListInstruments(ctx, exchangeName)
	if err != nil {
		return nil, err
	}
	for _, exs := range list {
		if exs != nil && exs.Symbol == symbol && !exs.Combined {
			return exs, nil
		}
	}
	// a listed instrument is scoped to its exchange: find it through the venue's alias
	aliases, err := catalog.On(q).ListAliases(ctx, exchangeName)
	if err != nil {
		return nil, err
	}
	for i := len(aliases) - 1; i >= 0; i-- {
		if a := aliases[i]; a.RawID == symbol {
			found, err := catalog.On(q).ListInstrumentsByIDs(ctx, []int32{a.Sid})
			if err != nil || len(found) == 0 || found[0].Combined {
				return nil, err
			}
			return found[0], nil
		}
	}
	return nil, nil
}

// retiredRangeTimeFrames are the stored timeframes whose range metadata proves a retired symbol has data.
var retiredRangeTimeFrames = []string{"1d", "1h", "15m", "5m", "1m"}

// klineRangeLookup returns the stored [start, stop) range of a symbol/timeframe (0, 0 = none).
// StorageHooks.KlineRangeLookup replaces it in tests.
func klineRangeLookup(ctx context.Context, state *catalog.Catalog, sid int32, timeFrame string) (int64, int64, error) {
	if hook := storage.Attached[catalogHooks](state.Storage()).KlineRangeLookup; hook != nil {
		return hook(state, sid, timeFrame)
	}
	q, conn, err := state.Conn(ctx)
	if err != nil {
		return 0, 0, err
	}
	defer conn.Release()
	start, stop := series.On(q).GetKlineRange(ctx, sid, timeFrame)
	return start, stop, nil
}

// RetiredSymbolReplayable reports whether a symbol missing from the exchange's current market table can still be
// replayed: the catalog knows it and its stored kline range (range metadata of the common timeframes, not the
// possibly synthetic DelistMs) overlaps the backtest window cfg.TimeRange. A symbol whose data ends before the
// window starts is not replayable (it would be dropped from every decision grid and only dilute the pool).
func RetiredSymbolReplayable(ctx context.Context, state *catalog.Catalog, exchangeName, symbol string, cfg *config.Config) bool {
	exs, err := storedRetiredSymbol(ctx, state, exchangeName, symbol, cfg)
	return err == nil && exs != nil
}

// storedRetiredSymbol returns a copy of the stored identity (listing/delisting times kept, so ensuring it never
// rewrites the catalog row) of a symbol that the catalog knows and whose stored data overlaps the backtest window;
// nil = not replayable.
func storedRetiredSymbol(ctx context.Context, state *catalog.Catalog, exchangeName, symbol string, cfg *config.Config) (*orm.Instrument, *errs.Error) {
	item, _, err := storedRetiredLookup(ctx, state, exchangeName, symbol, cfg)
	return item, err
}

// storedRetiredLookup is storedRetiredSymbol that also says whether the catalog knows the symbol at all (known with a
// nil item = known, but no stored data inside the window).
func storedRetiredLookup(ctx context.Context, state *catalog.Catalog, exchangeName, symbol string, cfg *config.Config) (*orm.Instrument, bool, *errs.Error) {
	if state == nil || cfg == nil || cfg.TimeRange == nil || cfg.TimeRange.StartMS <= 0 {
		return nil, false, nil
	}
	if state.SymbolCount() == 0 {
		// load the stored catalog without inserting anything
		if err := state.EnsureInstruments(ctx, nil, exchangeName); err != nil {
			return nil, false, err
		}
	}
	item := state.ResolveVenue(exchangeName, symbol)
	if item == nil || item.ID <= 0 {
		// the runtime state may hold only the symbols registered so far (it is not necessarily empty): ask the stored catalog
		// itself, without touching the state
		var err error
		if item, err = catalogSymbolLookup(ctx, state, exchangeName, symbol); err != nil {
			return nil, false, errs.New(core.ErrDbReadFail, err)
		}
		if item == nil || item.ID <= 0 {
			return nil, false, nil
		}
	}
	startMS, endMS := cfg.TimeRange.StartMS, cfg.TimeRange.EndMS
	for _, tf := range retiredRangeTimeFrames {
		lo, hi, err := klineRangeLookup(ctx, state, item.ID, tf)
		if err != nil {
			return nil, true, errs.New(core.ErrDbReadFail, err)
		}
		if hi > 0 && hi >= startMS && (endMS <= 0 || lo < endMS) {
			cp := *item
			return &cp, true, nil
		}
	}
	return nil, true, nil
}

// InitListDatesWithExchange initializes listing metadata using an explicit
// exchange, avoiding process-global exchange lookup for runtime-owned states.
func InitListDatesWithExchange(ctx context.Context, state *catalog.Catalog, exchange banexg.Venue) *errs.Error {
	if exchange == nil {
		return errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	if state == nil {
		return errs.NewMsg(core.ErrBadConfig, "symbol state is required")
	}
	pq, conn2, err2 := state.Conn(ctx)
	if err2 != nil {
		return err2
	}
	defer conn2.Release()
	spq := catalog.NewCatalogQueries(pq, state)
	exInfo := exchange.Info()
	exsList := state.ListVenue(exInfo.ID)
	marketMap := exchange.GetCurMarkets()
	for _, exs := range exsList {
		if exs.ListMs > 0 && exs.DelistMs > 0 {
			continue
		}
		mar, ok := marketMap[exs.Symbol]
		if !ok {
			continue
		}
		listMS, delistMS := exs.ListMs, exs.DelistMs
		changed := false
		if delistMS == 0 && mar.Expiry > 0 {
			delistMS = mar.Expiry
			changed = true
		}
		if listMS == 0 && mar.Created > 0 {
			// 只有合约有Created字段，现货需从k线计算
			listMS = mar.Created
			changed = true
		}
		if changed {
			err_ := spq.SetListMS(ctx, catalog.SetListMSParams{
				ID:       exs.ID,
				ListMs:   listMS,
				DelistMs: delistMS,
			})
			if err_ != nil {
				return storage.NewDbErr(core.ErrDbExecFail, err_)
			}
		}
	}
	return nil
}

// EnsureListDatesWithStateAndOptions performs low-frequency listing-date
// discovery with an explicit download/network policy. The supplied query and
// symbol state remain the only mutable owners touched by this operation.
func EnsureListDatesWithStateAndOptions(ctx context.Context, sess *storage.Queries, state *catalog.Catalog, exchange banexg.Venue,
	exsMap map[int32]*orm.Instrument, exsList []*orm.Instrument, options storage.KlineRuntimeOptions) *errs.Error {
	if err := storage.ValidateKlineRuntimeOptions(options); err != nil {
		return err
	}
	canDownload := options.AllowDownload()
	if exchange == nil {
		if !canDownload {
			return orm.KlineDownloadDisabledError("EnsureListDates")
		}
		return errs.NewMsg(core.ErrBadConfig, "EnsureListDates: exchange is required")
	}
	if !canDownload {
		return checkListDatesKnown(options, exsMap, exsList)
	}
	exInfo := exchange.Info()
	if exInfo.MarketType != banexg.MarketSpot {
		return nil
	}
	var stateErr error
	state, stateErr = catalog.ResolveQuerySymbolState(sess, state)
	if stateErr != nil {
		return errs.New(core.ErrBadConfig, stateErr)
	}
	generation := state.CatalogGeneration()
	candidates := claimListCandidates(state, exsMap, exsList)
	if len(candidates) == 0 {
		return nil
	}
	hasFetch := !options.NetDisable && exchange.HasApi(banexg.ApiFetchOHLCV, exInfo.MarketType)
	var prgBar *cliui.PrgBar
	cacheNum := len(candidates)
	if cacheNum > 10 && hasFetch {
		costSecs := float64(cacheNum) / 6
		log.Info("calculating listDates for new symbols", zap.Int("num", cacheNum),
			zap.Int("secs", int(costSecs)))
		prgBar = cliui.NewPrgBar(cacheNum, "InitListDates")
		defer prgBar.Close()
	}
	for i, exs := range candidates {
		if !state.HasCatalogGeneration(generation) {
			return nil
		}
		if prgBar != nil {
			prgBar.Add(1)
		}
		listMS, err := discoverListMS(ctx, sess, exchange, exs, hasFetch)
		if err != nil {
			return err
		}
		if listMS > 0 {
			latest, current, err := storeListMS(ctx, sess, state, generation, exs, listMS)
			if !current {
				return nil
			}
			if err != nil {
				return err
			}
			if latest != nil {
				candidates[i] = latest
			}
		}
	}
	refreshListDateSnapshots(state, exsMap, exsList)
	return nil
}

// checkListDatesKnown is the listing-date policy of a runtime that cannot download. Listing time unknown: a
// strict replay cannot be audited without it; a plain no-download backtest reads what the library holds for the
// symbol and only warns.
func checkListDatesKnown(options storage.KlineRuntimeOptions, exsMap map[int32]*orm.Instrument, exsList []*orm.Instrument) *errs.Error {
	check := func(exs *orm.Instrument) *errs.Error {
		if exs != nil && exs.ListMs != 0 {
			return nil
		}
		if options.StrictReplay {
			return orm.KlineDownloadDisabledError("EnsureListDates")
		}
		if exs != nil {
			log.Warn("listing time unknown, reading the stored klines as they are", zap.String("symbol", exs.Symbol))
		}
		return nil
	}
	for _, exs := range exsMap {
		if err := check(exs); err != nil {
			return err
		}
	}
	for _, exs := range exsList {
		if err := check(exs); err != nil {
			return err
		}
	}
	return nil
}

// needsListDiscovery reports whether the listing date of v is still to be discovered: it is unknown and no
// discovery was attempted before (tried). Pure.
func needsListDiscovery(v *orm.Instrument, tried map[int32]bool) bool {
	return v != nil && v.ListMs == 0 && !tried[v.ID]
}

// claimListCandidates selects the instruments whose listing date is to be discovered and marks them as tried in
// the state (TryListIDs, under TryListMu), so that concurrent and later calls skip them. It returns clones.
func claimListCandidates(state *catalog.Catalog, exsMap map[int32]*orm.Instrument, exsList []*orm.Instrument) []*orm.Instrument {
	state.TryListMu.Lock()
	defer state.TryListMu.Unlock()
	if state.TryListIDs == nil {
		state.TryListIDs = make(map[int32]bool)
	}
	candidates := make([]*orm.Instrument, 0, (len(exsMap)+len(exsList))/4)
	add := func(v *orm.Instrument) {
		if !needsListDiscovery(v, state.TryListIDs) {
			return
		}
		state.TryListIDs[v.ID] = true
		candidates = append(candidates, catalog.CloneExSymbol(v))
	}
	for _, v := range exsMap {
		add(v)
	}
	for _, v := range exsList {
		add(v)
	}
	return candidates
}

// fetchListMS locates the listing on daily bars first and refines it with 1m bars from that day. Daily bars
// reach back much further than 1m ones on venues that keep a limited 1m history (they would otherwise report a
// recent time as the listing), and a 1m-only search from the start of history is very slow on venues that page
// forward through every window.
func fetchListMS(fetcher banexg.OHLCVFetcher, symbol string) (int64, *errs.Error) {
	from := core.MSMinStamp
	days, dayErr := fetcher.FetchOHLCV(symbol, "1d", from, 1, nil)
	if dayErr == nil && len(days) > 0 {
		from = days[0].Time
	}
	klines, err := fetcher.FetchOHLCV(symbol, "1m", from, 1, nil)
	if err != nil {
		return 0, err
	}
	const dayMS = 24 * 60 * 60 * 1000
	if len(days) > 0 && dayErr == nil {
		// 1m bars that start later than the first listed day are only what the venue still keeps
		if len(klines) == 0 || klines[0].Time >= days[0].Time+2*dayMS {
			return days[0].Time, nil
		}
	}
	if len(klines) > 0 {
		return klines[0].Time, nil
	}
	return 0, dayErr
}

// discoverListMS finds the listing time of exs as the first bar, from the venue (hasFetch) or the stored 1m
// bars; 0 when there is none.
func discoverListMS(ctx context.Context, sess *storage.Queries, exchange banexg.Venue, exs *orm.Instrument, hasFetch bool) (int64, *errs.Error) {
	startMS := core.MSMinStamp
	if hasFetch {
		fetcher, err := exgvenue.Require[banexg.OHLCVFetcher](exchange)
		if err != nil {
			return 0, err
		}
		return fetchListMS(fetcher, exs.Symbol)
	}
	rows, err := series.On(sess).Read(ctx, series.ReadRequest{Ins: exs, TimeFrame: "1m", StartMS: startMS, EndMS: 0, Limit: 1, WithUnfinished: false})
	if len(rows) > 0 {
		return rows[0].TimeMS, err
	}
	return 0, err
}

// storeListMS writes the discovered listing time of exs under the catalog generation lock. current=false: the
// catalog generation changed meanwhile, nothing was written and the whole discovery stops. latest is the
// catalog's refreshed snapshot of the instrument.
func storeListMS(ctx context.Context, sess *storage.Queries, state *catalog.Catalog, generation uint64, exs *orm.Instrument, listMS int64) (latest *orm.Instrument, current bool, err *errs.Error) {
	unlockCatalog, current := state.LockCatalogGeneration(generation)
	if !current {
		return nil, false, nil
	}
	err_ := catalog.On(sess).SetListMSWithBase(ctx, state, catalog.SetListMSParams{
		ID:       exs.ID,
		ListMs:   listMS,
		DelistMs: exs.DelistMs,
	}, exs)
	unlockCatalog()
	if err_ != nil {
		return nil, true, storage.NewDbErr(core.ErrDbExecFail, err_)
	}
	return state.BySID(exs.ID), true, nil
}

// refreshListDateSnapshots replaces the entries of the caller-owned containers with the catalog's latest
// snapshots. Metadata updates use copy-on-write snapshots: filters and setup code observe the new snapshot
// without mutating an object that may already be read by another goroutine.
func refreshListDateSnapshots(state *catalog.Catalog, exsMap map[int32]*orm.Instrument, exsList []*orm.Instrument) {
	for id := range exsMap {
		if item := state.BySID(id); item != nil {
			exsMap[id] = item
		}
	}
	for i, item := range exsList {
		if item != nil {
			if latest := state.BySID(item.ID); latest != nil {
				exsList[i] = latest
			}
		}
	}
}

// LookupVenueMarket returns a venue's metadata of a symbol from its whole market table, whatever market type the
// session is set to: a session set to a contract type would otherwise rewrite a spot BASE/QUOTE symbol into
// BASE/QUOTE:SETTLE. It falls back to the session's own lookup.
func LookupVenueMarket(exchange banexg.Venue, symbol string) (*banexg.Market, *errs.Error) {
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	if markets := exchange.AllMarkets(); markets != nil {
		if mar := markets[symbol]; mar != nil && mar.Type != "" {
			return mar, nil
		}
	}
	return exchange.GetMarket(symbol)
}

// catalogHooks are the test seams of the symbol listing: SymbolLookup replaces the read of one symbol identity
// from the stored catalog, KlineRangeLookup the stored [start, stop) range of a symbol/timeframe.
type catalogHooks struct {
	SymbolLookup     func(state *catalog.Catalog, exchangeName, symbol string) (*orm.Instrument, error)
	KlineRangeLookup func(state *catalog.Catalog, sid int32, timeFrame string) (int64, int64, error)
}
