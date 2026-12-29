package catalog

import (
	"context"
	"fmt"
	"slices"
	"strings"

	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// BindMarkets attaches the runtime's market contexts to the catalog. From then on an instrument reaches its
// market with MarketOf (sid -> Instrument -> MarketCtx: venues, accounts, profile), Resolve looks symbols up in
// the markets instead of one default venue, and the rule profile of an instrument is its market's profile.
func (s *Catalog) BindMarkets(markets *exgmarket.Markets) {
	if s == nil {
		return
	}
	s.markets.Store(markets)
	s.marketOf.Clear()
	s.SetRuleProfiles(nil, s.marketProfile)
}

// Markets returns the market contexts bound to the catalog, nil when none are.
func (s *Catalog) Markets() *exgmarket.Markets {
	if s == nil {
		return nil
	}
	return s.markets.Load()
}

// marketProfile names the rule profile of an instrument: the profile of its market, else the default derived
// from its asset class and currency.
func (s *Catalog) marketProfile(ins *orm.Instrument) string {
	if market := s.MarketOf(ins); market != nil && market.Profile != "" {
		return market.Profile
	}
	return DefaultRuleProfile(ins)
}

// InMarket reports whether an instrument belongs to a market: one of the market's venues lists it and the
// market's instrument filter accepts it.
func (s *Catalog) InMarket(ins *orm.Instrument, market *exgmarket.MarketCtx) bool {
	if s == nil || ins == nil || market == nil {
		return false
	}
	if !s.OnVenue(ins, market.DataVenueID()) {
		if trade := market.TradeVenueID(); trade == "" || !s.OnVenue(ins, trade) {
			return false
		}
	}
	return market.Accepts(ins.Asset, ins.Kind, ins.Inverse, ins.Quote, ins.Settle)
}

// MarketOf returns the market an instrument belongs to: the first bound market, in label order, that lists and
// accepts it. nil = no market is bound or none takes the instrument (a custom series, a reference instrument
// outside the configured markets). The answer is cached per sid.
func (s *Catalog) MarketOf(ins *orm.Instrument) *exgmarket.MarketCtx {
	if s == nil || ins == nil {
		return nil
	}
	markets := s.markets.Load()
	if markets.Len() == 0 {
		return nil
	}
	if ins.ID > 0 {
		if cached, ok := s.marketOf.Load(ins.ID); ok {
			return cached.(*exgmarket.MarketCtx)
		}
	}
	for _, market := range markets.List() {
		if s.InMarket(ins, market) {
			if ins.ID > 0 {
				s.marketOf.Store(ins.ID, market)
			}
			market.AddCalendar(ins.CalendarID)
			return market
		}
	}
	return nil
}

// MarketLabel is the label of the market of an instrument ("" outside every market, or for a nil catalog).
func (s *Catalog) MarketLabel(ins *orm.Instrument) string {
	if market := s.MarketOf(ins); market != nil {
		return market.Label
	}
	return ""
}

// MarketOfSID is MarketOf for a sid.
func (s *Catalog) MarketOfSID(sid int32) *exgmarket.MarketCtx {
	return s.MarketOf(s.BySID(sid))
}

// MarketOfSymbol returns the market of a canonical symbol of the runtime (Resolve), nil when it is unknown.
func (s *Catalog) MarketOfSymbol(symbol string) *exgmarket.MarketCtx {
	if s == nil {
		return nil
	}
	ins, err := s.Resolve(symbol)
	if err != nil {
		return nil
	}
	return s.MarketOf(ins)
}

// MarketFor is MarketOf with the single-market fallback: an instrument no market lists (a custom series, an
// instrument the venue dropped) is served by the runtime's only market when it has exactly one. With several
// markets it stays nil: nothing guesses a venue.
func (s *Catalog) MarketFor(ins *orm.Instrument) *exgmarket.MarketCtx {
	if market := s.MarketOf(ins); market != nil {
		return market
	}
	if markets := s.Markets(); markets.Len() == 1 {
		return markets.First()
	}
	return nil
}

// MarketForSymbol is MarketFor for a canonical symbol; an unknown symbol also falls back to the only market.
func (s *Catalog) MarketForSymbol(symbol string) *exgmarket.MarketCtx {
	if s == nil {
		return nil
	}
	if ins, err := s.Resolve(symbol); err == nil {
		return s.MarketFor(ins)
	}
	if markets := s.Markets(); markets.Len() == 1 {
		return markets.First()
	}
	return nil
}

// DataExchange returns the venue market data of an instrument is read from (MarketFor), with a typed error when
// the instrument belongs to no market of this runtime.
func (s *Catalog) DataExchange(ins *orm.Instrument) (banexg.Venue, *errs.Error) {
	market := s.MarketFor(ins)
	if market == nil || market.DataExchange() == nil {
		return nil, errs.NewMsg(errs.CodeNotSupport, "instrument %s belongs to no market of this runtime: no data venue", insName(ins))
	}
	return market.DataExchange(), nil
}

// TradeExchange returns the venue orders of an instrument are sent to, with a typed error when its market has no
// broker or it belongs to no market.
func (s *Catalog) TradeExchange(ins *orm.Instrument) (banexg.Venue, *errs.Error) {
	market := s.MarketFor(ins)
	if market == nil {
		return nil, errs.NewMsg(errs.CodeNotSupport, "instrument %s belongs to no market of this runtime: no trading venue", insName(ins))
	}
	return market.TradeExchange()
}

// PaperExchange returns the venue whose instrument rules simulated fills of an instrument use (the broker when
// the market has one, else the data venue); nil when the instrument belongs to no market.
func (s *Catalog) PaperExchange(ins *orm.Instrument) banexg.Venue {
	market := s.MarketFor(ins)
	if market == nil {
		return nil
	}
	return market.PaperExchange()
}

// SymbolExchange returns the data venue of a canonical symbol (MarketForSymbol), nil when no market serves it.
func (s *Catalog) SymbolExchange(symbol string) banexg.Venue {
	if market := s.MarketForSymbol(symbol); market != nil {
		return market.DataExchange()
	}
	return nil
}

// SymbolPaperExchange is PaperExchange for a canonical symbol.
func (s *Catalog) SymbolPaperExchange(symbol string) banexg.Venue {
	if market := s.MarketForSymbol(symbol); market != nil {
		return market.PaperExchange()
	}
	return nil
}

func insName(ins *orm.Instrument) string {
	if ins == nil {
		return "<nil>"
	}
	return ins.Key()
}

// lookupMarket returns the instrument a market's venues know as symbol, when the market accepts it.
func (s *Catalog) lookupMarket(market *exgmarket.MarketCtx, symbol string) *orm.Instrument {
	if market == nil {
		return nil
	}
	item := s.ResolveVenue(market.DataVenueID(), symbol)
	if item == nil {
		if trade := market.TradeVenueID(); trade != "" && trade != market.DataVenueID() {
			item = s.ResolveVenue(trade, symbol)
		}
	}
	if item == nil || !market.Accepts(item.Asset, item.Kind, item.Inverse, item.Quote, item.Settle) {
		return nil
	}
	return item
}

// ResolveIn looks a canonical symbol up in one market.
func (s *Catalog) ResolveIn(market *exgmarket.MarketCtx, symbol string) (*orm.Instrument, *errs.Error) {
	if s == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "instrument catalog is required")
	}
	if market == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "market is required to resolve %s", symbol)
	}
	if item := s.lookupMarket(market, symbol); item != nil {
		return item, nil
	}
	return nil, errs.NewMsg(core.ErrInvalidSymbol, "%s is not an instrument of market %s", symbol, market.Label)
}

// ListMarket returns the cached instruments of a market, by sid.
func (s *Catalog) ListMarket(market *exgmarket.MarketCtx) map[int32]*orm.Instrument {
	res := make(map[int32]*orm.Instrument)
	if s == nil || market == nil {
		return res
	}
	for sid, ins := range s.ListVenue("") {
		if s.InMarket(ins, market) {
			res[sid] = ins
		}
	}
	return res
}

// MarketSymbols is ListMarket keyed by symbol.
func (s *Catalog) MarketSymbols(market *exgmarket.MarketCtx) map[string]*orm.Instrument {
	res := make(map[string]*orm.Instrument)
	for _, ins := range s.ListMarket(market) {
		res[ins.Symbol] = ins
	}
	return res
}

// symbolCandidate is one instrument a configured name may mean.
type symbolCandidate struct {
	symbol, quote, settle string
	expiry                int64
	active                bool
}

// MarketSymbol turns a name written in the configuration (`pairs`, policy pairs, a universe) into the canonical
// symbol of an instrument of the market. A name is either a symbol of the market's venue, or a short name: the
// base of exactly one instrument once the market's quote preference is applied (`BTC` in a market whose quote is
// USDT). The lookup uses the venue's market table and the instrument catalog: the base, quote and settle
// currencies are the venue's fields, nothing is parsed from the name. prefer lists further quote currencies to
// prefer (the base currency) after the market's own.
func (s *Catalog) MarketSymbol(market *exgmarket.MarketCtx, name string, prefer ...string) (string, *errs.Error) {
	if market == nil {
		return "", errs.NewMsg(core.ErrBadConfig, "market is required to resolve %s", name)
	}
	name = strings.TrimSpace(name)
	if name == "" {
		return "", errs.NewMsg(core.ErrInvalidSymbol, "empty symbol in market %s", market.Label)
	}
	exchange := market.DataExchange()
	venueID := market.DataVenueID()
	var info *banexg.ExgInfo
	var table banexg.MarketMap
	if exchange != nil {
		info = exchange.Info()
		table = exchange.AllMarkets()
	}
	accepts := func(mar *banexg.Market) bool {
		ins, err := orm.NewInstrument(venueID, info, mar)
		return err == nil && market.Accepts(ins.Asset, ins.Kind, ins.Inverse, ins.Quote, ins.Settle)
	}
	// 1. the name is a symbol of the venue or of the catalog
	if mar := table[name]; mar != nil && accepts(mar) {
		return mar.Symbol, nil
	}
	if s != nil {
		if item := s.lookupMarket(market, name); item != nil {
			return item.Symbol, nil
		}
	}
	// 2. the name is a base currency / root: collect the market's instruments with that base
	var cands []symbolCandidate
	seen := make(map[string]bool)
	for _, mar := range table {
		if mar == nil || mar.Base != name || seen[mar.Symbol] || !accepts(mar) {
			continue
		}
		seen[mar.Symbol] = true
		cands = append(cands, symbolCandidate{mar.Symbol, mar.Quote, mar.Settle, mar.Expiry, mar.Active})
	}
	if s != nil {
		for _, ins := range s.ListMarket(market) {
			if ins.Base != name || seen[ins.Symbol] {
				continue
			}
			seen[ins.Symbol] = true
			cands = append(cands, symbolCandidate{ins.Symbol, ins.Quote, ins.Settle, ins.Expiry, ins.DelistMs == 0})
		}
	}
	if len(cands) == 0 {
		return "", errs.NewMsg(core.ErrInvalidSymbol, "%s is not an instrument of market %s (venue %s)", name, market.Label, venueID)
	}
	quotes := append(slices.Clone(market.Quotes), prefer...)
	rank := func(c symbolCandidate) int {
		score := 0
		if idx := slices.Index(quotes, c.quote); idx >= 0 {
			score += idx * 8
		} else {
			score += len(quotes)*8 + 8
		}
		if !c.active {
			score += 4
		}
		if c.expiry > 0 {
			score += 2
		}
		if c.settle != "" && c.settle != c.quote {
			score++
		}
		return score
	}
	slices.SortFunc(cands, func(a, b symbolCandidate) int {
		if d := rank(a) - rank(b); d != 0 {
			return d
		}
		return strings.Compare(a.symbol, b.symbol)
	})
	if len(cands) > 1 && rank(cands[0]) == rank(cands[1]) {
		names := make([]string, 0, len(cands))
		for _, c := range cands {
			names = append(names, c.symbol)
		}
		return "", errs.NewMsg(core.ErrInvalidSymbol, "%s is ambiguous in market %s: %s; write the full symbol or set markets.%s.quote",
			name, market.Label, strings.Join(names, ", "), market.Label)
	}
	return cands[0].symbol, nil
}

// ResolveMarketSymbols resolves a list of configured names with MarketSymbol, keeping order and dropping
// duplicates.
func (s *Catalog) ResolveMarketSymbols(market *exgmarket.MarketCtx, names []string, prefer ...string) ([]string, *errs.Error) {
	res := make([]string, 0, len(names))
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		symbol, err := s.MarketSymbol(market, name, prefer...)
		if err != nil {
			return nil, err
		}
		if !seen[symbol] {
			seen[symbol] = true
			res = append(res, symbol)
		}
	}
	return res, nil
}

// MarketSyncOptions is the context of an instrument sync of a runtime's markets.
type MarketSyncOptions struct {
	// Config, DataDir and Core give the configured market snapshot and the run mode. A back-test, a data run or
	// an offline run never replaces stored facts from the market table it loaded; it only adds what is missing.
	Config  *config.Config
	DataDir string
	Core    *core.State
	NowMS   int64
}

// MarketSyncReport says what the sync of one venue of one market did.
type MarketSyncReport struct {
	Market string // market label
	Venue  string // venue id
	// Role is "data" or "broker".
	Role string
	// Authority: the venue's facts were written to known instruments (it is the market's rule authority).
	Authority bool
	// Persisted: the master was written (SyncVenue on a live run, or instruments added or completed on any run).
	// False: the stored master was only loaded, or, without storage, the venue's instruments were registered in
	// memory.
	Persisted bool
	Listed    int // instruments of the market the venue lists
	// NamesWritten is the number of instrument_name rows written (new or changed display names).
	NamesWritten int
	SyncReport
}

// SyncMarkets brings the instrument master up to date with the venues of every market, in label order. It is
// the one start-up path of live robots, back-tests and tools:
//
//   - each market syncs from its DATA venue: unknown instruments are added with the venue's facts, calendar id
//     and alias;
//   - the rule authority of a market is its trading venue when it has one, else its data venue: a broker
//     that differs from the data venue is synced after it and its facts replace the data venue's on the same
//     sid (the calendar stays the data venue's); the data venue then only contributes identity and listing
//     state (SyncOptions.KeepFacts);
//   - only a live run with a venue market table that is authoritative refreshes stored facts and listing state
//     (SyncVenue). A back-test, data run, offline run or a run on a configured market snapshot loads what the
//     master knows of the venues and never replaces a stored fact;
//   - every run fills what the master lacks from the table it loaded (completeVenueMaster): instruments the
//     master does not know, and instruments stored without facts (rows carried over from the former exsymbol
//     catalog), which get the venue's facts or, when the venue dropped them, the currencies their symbol names;
//   - a catalog without storage registers the venue's instruments in memory.
//
// Only the instruments the market's filter accepts are touched.
func (s *Catalog) SyncMarkets(ctx context.Context, markets *exgmarket.Markets, opts MarketSyncOptions) ([]*MarketSyncReport, *errs.Error) {
	if s == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "instrument catalog is required")
	}
	var reports []*MarketSyncReport
	for _, market := range markets.List() {
		separate := market.Trade != nil && market.Trade != market.Data
		report, err := s.syncMarketVenue(ctx, market, market.Data, "data", !separate, false, opts)
		if err != nil {
			return reports, err
		}
		reports = append(reports, report)
		if separate {
			report, err = s.syncMarketVenue(ctx, market, market.Trade, "broker", true, true, opts)
			if err != nil {
				return reports, err
			}
			reports = append(reports, report)
		}
	}
	// instruments may have moved between "no market" and a market
	s.marketOf.Clear()
	return reports, nil
}

// LiveSyncOptions scopes an instrument sync to what a venue session is authoritative for: the tradable markets
// of its current market type (GetCurMarkets). all is the whole market table it loaded. An instrument is judged
// (delisted, relisted) only when it is of that market type and either is one of those markets or is missing
// from the whole table; a symbol the venue still returns outside that set (inactive, another market or contract
// type) is left alone.
//
// false = do not refresh the master from the table (the caller may still add what the master lacks, see
// completeVenueMaster): the table is not the venue's live market table (a back-test or data run may read a
// configured historical snapshot), the session is offline, it is loaded per symbol (it only holds what the
// master already knows), or it is empty.
func LiveSyncOptions(exchange banexg.Venue, runtimeCore *core.State, all banexg.MarketMap) (SyncOptions, bool) {
	if exchange == nil || exchange.Info() == nil || len(all) == 0 {
		return SyncOptions{}, false
	}
	if runtimeCore != nil && (runtimeCore.IsBacktest() || runtimeCore.Mode() == core.ModeData || runtimeCore.NetDisabled()) {
		return SyncOptions{}, false
	}
	if exchange.GetNetDisable() {
		return SyncOptions{}, false
	}
	if _, scoped := exgvenue.Capability[banexg.SymbolScopedMarketLoader](exchange); scoped {
		return SyncOptions{}, false
	}
	current := exchange.GetCurMarkets()
	if len(current) == 0 {
		return SyncOptions{}, false
	}
	marketType := exchange.Info().MarketType
	return SyncOptions{Markets: current, Covers: func(ins *orm.Instrument) bool {
		if exgmarket.MarketTypeOf(ins.Kind, ins.Inverse) != marketType {
			return false
		}
		return current[ins.Symbol] != nil || all[ins.Symbol] == nil
	}}, true
}

// venueSyncPlan is what syncMarketVenue does with a venue's market table on a storage-backed catalog.
type venueSyncPlan struct {
	// Live: the table is the venue's live one, so the master is refreshed through SyncVenue with Sync; false =
	// only read what the master knows.
	Live bool
	Sync SyncOptions
	// Listed counts the table's instruments this market accepts (set on a live plan).
	Listed int
}

// planVenueSync decides, purely, whether and how the master of a venue is refreshed: a configured historical
// snapshot (snapshot) is never live; a live table is narrowed to the instruments the market accepts; keepFacts
// follows !authority (a non-authoritative venue never overwrites facts), keepCalendar and nowMS pass through.
func planVenueSync(sync SyncOptions, live, snapshot bool, accepts func(*banexg.Market) bool,
	marketAccepts func(*orm.Instrument) bool, authority, keepCalendar bool, nowMS int64) venueSyncPlan {
	if snapshot {
		sync.MarketSnapshot = true
		return venueSyncPlan{Sync: sync}
	}
	if !live {
		return venueSyncPlan{Sync: sync}
	}
	scoped := make(banexg.MarketMap, len(sync.Markets))
	for symbol, mar := range sync.Markets {
		if accepts(mar) {
			scoped[symbol] = mar
		}
	}
	covers := sync.Covers
	sync.Markets = scoped
	sync.Covers = func(ins *orm.Instrument) bool { return covers(ins) && marketAccepts(ins) }
	sync.KeepFacts, sync.KeepCalendar, sync.NowMS = !authority, keepCalendar, nowMS
	return venueSyncPlan{Live: true, Sync: sync, Listed: len(scoped)}
}

func (s *Catalog) syncMarketVenue(ctx context.Context, market *exgmarket.MarketCtx, venue *exgmarket.Venue, role string,
	authority, keepCalendar bool, opts MarketSyncOptions,
) (*MarketSyncReport, *errs.Error) {
	report := &MarketSyncReport{Market: market.Label, Role: role, Authority: authority}
	exchange := venue.Exchange()
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "market %s: %s venue is not created", market.Label, role)
	}
	report.Venue = venue.ID
	info := exchange.Info()
	all, err := LoadMarkets(s, exchange, false, MarketLoad{Config: opts.Config, DataDir: opts.DataDir, Core: opts.Core, Ctx: ctx})
	if err != nil {
		hint := ""
		if err.Code == errs.CodeNetFail || err.Code == errs.CodeConnectFail {
			hint = fmt.Sprintf(" (check the network; behind a firewall or proxy set venues.%s.proxy in the config)", venue.ID)
		}
		return nil, errs.NewMsg(err.Code, "market %s: load markets of %s venue %s: %s%s", market.Label, role, venue.ID, err.Short(), hint)
	}
	if UsesStoredMaster(s, exchange, MarketLoad{Config: opts.Config, Core: opts.Core}) {
		// the stored master is the source: nothing to refresh, add or complete from the table built from it
		report.Listed = len(all)
		return report, nil
	}
	accepts := func(mar *banexg.Market) (*orm.Instrument, bool) {
		ins, insErr := orm.NewInstrument(venue.ID, info, mar)
		if insErr != nil {
			return nil, false
		}
		return ins, market.Accepts(ins.Asset, ins.Kind, ins.Inverse, ins.Quote, ins.Settle)
	}
	if s.Storage() == nil {
		return s.syncMarketVenueMemory(venue.ID, all, accepts, authority, keepCalendar, report)
	}
	sync, live := LiveSyncOptions(exchange, opts.Core, all)
	plan := planVenueSync(sync, live, hasConfiguredMarketSnapshotForConfig(opts.Config, venue.ID, opts.Core),
		func(mar *banexg.Market) bool { _, ok := accepts(mar); return ok },
		func(ins *orm.Instrument) bool {
			return market.Accepts(ins.Asset, ins.Kind, ins.Inverse, ins.Quote, ins.Settle)
		},
		authority, keepCalendar, opts.NowMS)
	if !plan.Live {
		if err := s.loadVenueMaster(ctx, venue.ID); err != nil {
			return nil, err
		}
	} else {
		report.Listed = plan.Listed
		if plan.Listed == 0 {
			return report, nil
		}
		done, syncErr := s.SyncVenue(ctx, exchange, plan.Sync)
		if syncErr != nil {
			return nil, errs.NewMsg(syncErr.Code, "market %s: sync instruments from %s venue %s: %s", market.Label, role, venue.ID, syncErr.Short())
		}
		report.SyncReport, report.Persisted = *done, true
	}
	// what the master lacks is filled in every run mode: unknown instruments (not on a live run, SyncVenue
	// added them) and instruments stored without facts
	if err := s.completeVenueMaster(ctx, market, venue.ID, exchange, all, !plan.Live, report); err != nil {
		return nil, errs.NewMsg(err.Code, "market %s: complete instruments from %s venue %s: %s", market.Label, role, venue.ID, err.Short())
	}
	s.syncInstrumentNames(ctx, venue.ID, all, accepts, opts.NowMS, report)
	return report, nil
}

// syncMarketVenueMemory registers the venue's instruments of this market in a catalog without storage.
func (s *Catalog) syncMarketVenueMemory(venueID string, all banexg.MarketMap, accepts func(*banexg.Market) (*orm.Instrument, bool),
	authority, keepCalendar bool, report *MarketSyncReport) (*MarketSyncReport, *errs.Error) {
	symbols := make([]string, 0, len(all))
	for symbol := range all {
		symbols = append(symbols, symbol)
	}
	slices.Sort(symbols)
	for _, symbol := range symbols {
		want, ok := accepts(all[symbol])
		if !ok {
			continue
		}
		report.Listed++
		cur := s.Get(want.Scope, want.Symbol)
		if cur == nil {
			cur = s.ByAlias(venueID, want.Symbol)
		}
		if cur == nil {
			// another runtime of the process may already have reserved a sid for this identity
			allocator := s.SidAllocator()
			unlock := allocator.LockEnsure()
			reserved, resErr := ResolveEnsuredSymbolLocked(allocator, s, want)
			unlock()
			if resErr != nil {
				return nil, errs.New(core.ErrBadConfig, resErr)
			}
			if reserved == nil {
				want.ID = s.NextSID()
				if cacheErr := s.CacheChecked(want); cacheErr != nil {
					return nil, errs.New(core.ErrBadConfig, cacheErr)
				}
			}
			cur = s.Get(want.Scope, want.Symbol)
			report.Added++
		} else if authority {
			merged := mergeVenueFacts(cur, want, nil) // no storage: no series to protect
			if keepCalendar && cur.CalendarID != "" {
				merged.CalendarID, merged.TZ = cur.CalendarID, cur.TZ
			}
			if !merged.SameFacts(cur) {
				if pubErr := s.publish(merged, nil); pubErr != nil {
					return nil, errs.New(core.ErrBadConfig, pubErr)
				}
				report.Updated++
			}
		}
		if cur == nil {
			return nil, errs.NewMsg(core.ErrRunTime, "instrument %s was not registered", want.Key())
		}
		alias := &orm.SymbolAlias{Sid: cur.ID, Source: venueID, RawID: want.Symbol}
		if !s.hasAlias(alias) {
			s.CacheAlias(alias)
			report.Aliased++
		}
	}
	return report, nil
}

// loadVenueMaster reads what the master knows of a venue (its own scope and every instrument it aliases) into
// the catalog without writing anything.
func (s *Catalog) loadVenueMaster(ctx context.Context, venue string) *errs.Error {
	return s.loadScopes(ctx, venue)
}

// FindMarket resolves a name written in the configuration to (market, canonical symbol): the first market, in
// label order, among the bound markets named by labels (none = all) that reads the name. A name that two markets
// list is not an error (it is two instruments): FindMarket answers with the first, FindMarkets with all of them.
func (s *Catalog) FindMarket(name string, labels []string, prefer ...string) (*exgmarket.MarketCtx, string, *errs.Error) {
	refs, err := s.FindMarkets(name, labels, prefer...)
	if err != nil {
		return nil, "", err
	}
	return refs[0].Market, refs[0].Symbol, nil
}

// ResolveConfigSymbols rewrites the instrument names of a runtime configuration (`pairs`, `run_policy[].pairs`
// and the keys of `run_policy[].pair_params`) into canonical pair names of the bound markets, in place. A name
// resolves in every market of its scope (a policy's `markets`, all markets for the global `pairs`), so a symbol
// listed by two markets becomes two entries. The canonical name is the plain symbol, or `label@symbol` when more
// than one bound market lists that symbol (resolve it to instruments with ResolveNames or Lookup). The venue
// market tables must be loaded (SyncMarkets).
func (s *Catalog) ResolveConfigSymbols(cfg *config.Config) *errs.Error {
	if cfg == nil {
		return nil
	}
	prefer := cfg.QuoteCurrencies()
	expand := func(name string, labels []string) ([]string, *errs.Error) {
		refs, err := s.FindMarkets(name, labels, prefer...)
		if err != nil {
			return nil, err
		}
		res := make([]string, 0, len(refs))
		for _, ref := range refs {
			res = append(res, s.ConfigPairName(ref.Market, ref.Symbol))
		}
		return res, nil
	}
	resolve := func(names []string, labels []string) ([]string, *errs.Error) {
		if len(names) == 0 {
			return names, nil
		}
		res := make([]string, 0, len(names))
		seen := make(map[string]bool, len(names))
		for _, name := range names {
			items, err := expand(name, labels)
			if err != nil {
				return nil, err
			}
			for _, item := range items {
				if !seen[item] {
					seen[item] = true
					res = append(res, item)
				}
			}
		}
		return res, nil
	}
	var err *errs.Error
	if cfg.Pairs, err = resolve(cfg.Pairs, nil); err != nil {
		return err
	}
	for _, policy := range cfg.TimeSeriesPolicies() {
		if policy == nil {
			continue
		}
		labels := cfg.PolicyMarkets(policy)
		if policy.Pairs, err = resolve(policy.Pairs, labels); err != nil {
			return errs.NewMsg(err.Code, "run_policy %s: %s", policy.Name, err.Short())
		}
		if len(policy.PairParams) > 0 {
			params := make(map[string]map[string]float64, len(policy.PairParams))
			for name, item := range policy.PairParams {
				items, findErr := expand(name, labels)
				if findErr != nil {
					return errs.NewMsg(findErr.Code, "run_policy %s pair_params: %s", policy.Name, findErr.Short())
				}
				for _, key := range items {
					params[key] = item
				}
			}
			policy.PairParams = params
		}
	}
	return nil
}
