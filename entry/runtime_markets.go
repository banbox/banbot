package entry

import (
	"context"
	"maps"
	"slices"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5/pgxpool"
)

// marketForIdentity finds the market that reads venue with the given venue market type ("" = any), in label
// order. Requests that still name data by (venue id, market type) - stored series, the spider protocol, the data
// server, order tools - are mapped to a market of the runtime here.
func marketForIdentity(markets *exg.Markets, venue, marketType string) *exg.MarketCtx {
	for _, market := range markets.List() {
		if market.DataVenueID() != venue {
			continue
		}
		if marketType == "" || marketTypeOf(market) == marketType {
			return market
		}
	}
	return nil
}

// marketTypeOf is the venue market type a market's data session works on: the configured `type`, else the
// session's own default.
func marketTypeOf(market *exg.MarketCtx) string {
	if market == nil {
		return ""
	}
	if market.Type != "" {
		return market.Type
	}
	if exchange := market.DataExchange(); exchange != nil {
		if info := exchange.Info(); info != nil {
			return info.MarketType
		}
	}
	return ""
}

// identityConfig narrows a normalized configuration to ONE market that reads and trades venue with the given
// market type. A configured market of that venue and type is kept as it is. Otherwise the market is derived from
// a configured market of the same venue (its rule profile and venue options, the requested type, no instrument
// filter) under the label "<venue>_<type>". When no market of the configuration uses the venue, the rule profile
// cannot be derived and NormalizeMarkets reports `markets.<label>.profile is required`.
func identityConfig(cfg *config.Config, venue, marketType string) (*config.Config, *errs.Error) {
	if cfg == nil || venue == "" {
		return nil, errs.NewMsg(core.ErrBadConfig, "a venue is required")
	}
	child := cfg.Clone()
	var keep string
	var sibling *config.MarketConfig
	for _, label := range child.MarketLabels() {
		market := child.Markets[label]
		if market == nil || market.DataVenue() != venue {
			continue
		}
		if sibling == nil {
			sibling = market
		}
		if marketType == "" || market.Type == marketType {
			keep = label
			break
		}
	}
	if keep != "" {
		child.Markets = map[string]*config.MarketConfig{keep: child.Markets[keep]}
	} else {
		label := venue
		if marketType != "" {
			label = venue + "_" + marketType
		}
		child.Markets = config.SingleMarket(label, venue, marketType)
		if sibling != nil {
			derived := child.Markets[label]
			derived.Profile = sibling.Profile
			derived.Options = sibling.Clone().Options
			if sibling.TradeVenue() != venue {
				// the configured market only reads this venue: the derived one does not trade on it either
				derived.Venue, derived.Data = "", venue
			}
		}
	}
	// drop what refers to the markets that were left out
	// (Config.Clone shares the account map and the policies with the parent: copy before narrowing)
	brokers := child.TradeVenues()
	child.Accounts = maps.Clone(child.Accounts)
	for name, account := range child.Accounts {
		if account != nil && account.Venue != "" && !slices.Contains(brokers, account.Venue) {
			delete(child.Accounts, name)
		}
	}
	child.RunPolicy = slices.Clone(child.RunPolicy)
	for i, policy := range child.RunPolicy {
		if policy != nil {
			policy = policy.Clone()
			policy.Markets = slices.DeleteFunc(policy.Markets, func(label string) bool { return child.Markets[label] == nil })
			child.RunPolicy[i] = policy
		}
	}
	if err := child.NormalizeMarkets(); err != nil {
		return nil, err
	}
	return child, nil
}

// identityRuntime resolves the data runtime of a (venue id, market type) identity: the view of the market of rt
// that reads that venue, else a child data runtime of the session composed like every other runtime (venue
// sessions of the session, runtime, SyncMarkets).
func (s *explicitEntrySession) identityRuntime(ctx context.Context, rt *runtime.Runtime, parent *config.Snapshot, name, marketType string) (*data.RuntimeDeps, func(), *errs.Error) {
	if rt != nil {
		if market := marketForIdentity(rt.Markets, name, marketType); market != nil {
			return rt.DataDeps().ForMarket(market), func() {}, nil
		}
	}
	if s == nil || parent == nil || parent.View() == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "runtime session is not configured")
	}
	cfg, err := identityConfig(parent.View(), name, marketType)
	if err != nil {
		return nil, nil, err
	}
	snapshot := config.NewSnapshotWithDirs(cfg, parent.DataDir, parent.StrategyDir, parent.Location())
	child, err := s.newRuntimeContext(ctx, snapshot, core.RunModeData, btime.UTCStamp())
	if err != nil {
		return nil, nil, err
	}
	return child.DataDeps(), func() { child.Shutdown() }, nil
}

// identityExchange returns the data venue session of a (venue id, market type) identity with its market table
// loaded: the session of rt's market, else a session owned by this entry session.
func (s *explicitEntrySession) identityExchange(markets *exg.Markets, parent *config.Snapshot, name, marketType string) (banexg.BanExchange, *errs.Error) {
	if market := marketForIdentity(markets, name, marketType); market != nil {
		return market.DataExchange(), nil
	}
	if s == nil || parent == nil || parent.View() == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime session is not configured")
	}
	cfg, err := identityConfig(parent.View(), name, marketType)
	if err != nil {
		return nil, err
	}
	created, err := s.marketsFor(cfg, core.RunModeData)
	if err != nil {
		return nil, err
	}
	exchange := created.First().DataExchange()
	if _, err = exchange.LoadMarkets(false, nil); err != nil {
		return nil, err
	}
	return exchange, nil
}

// marketFlagHint tells how a command-line tool selects one market of a runtime that has several.
const marketFlagHint = "--market <label>"

// runtimeToolQueries opens a query session of a runtime for a command-line tool. A query session reads listing
// and alignment metadata from ONE venue session, so a tool that is not scoped to an instrument works on the
// runtime's only market or the market named by label (--market): with several markets and no label it fails
// with the typed error of Markets.Pick, which lists the labels. The instrument master of the venues is already
// loaded (Runtime.SyncMarkets).
func runtimeToolQueries(rt *runtime.Runtime, cfg *config.Config, operation, label string) (*storage.Queries, *pgxpool.Conn, *errs.Error) {
	market, err := rt.Markets.Pick(operation, label, marketFlagHint)
	if err != nil {
		return nil, nil, err
	}
	q, conn, err := rt.Storage.Conn(rt.Context())
	if err != nil {
		return nil, nil, err
	}
	return catalog.On(q).WithSeriesCatalog(rt.Symbols).WithExchange(market.DataExchange()).
		WithKlineRuntimeOptions(storage.NewKlineRuntimeOptions(rt.Core, cfg, rt.Clock.TimeMS(), rt.Storage)), conn, nil
}

// ensureVenues creates the venue sessions of the configuration for the execution compositions of the session
// (Hub robots, embedded account owners), loads the market table of every trading session and the contract margin
// rules, and remembers them. Every market of the configuration is kept: an execution account trades the markets
// of its own broker (accountVenue) and only reads the others.
func (s *explicitEntrySession) ensureVenues(snapshot *config.Snapshot, mode string) (*exg.Markets, *errs.Error) {
	if s == nil || snapshot == nil || snapshot.View() == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime session is not configured")
	}
	markets, err := s.marketsFor(snapshot.View(), mode)
	if err != nil {
		return nil, err
	}
	for _, venue := range markets.TradeVenues() {
		if _, err = venue.Exchange().LoadMarkets(false, map[string]any{banexg.ParamContext: s.ctx}); err != nil {
			return nil, err
		}
	}
	s.marketsMu.Lock()
	defer s.marketsMu.Unlock()
	if s.brackets == nil {
		s.brackets = make(map[banexg.BanExchange]bool)
	}
	if err = initLeverageBrackets(markets, snapshot, mode, s.netDisable, s.logger, s.brackets); err != nil {
		return nil, err
	}
	s.live = markets
	return markets, nil
}

// liveMarkets are the venue sessions of ensureVenues, nil before it.
func (s *explicitEntrySession) liveMarkets() *exg.Markets {
	if s == nil {
		return nil
	}
	s.marketsMu.Lock()
	defer s.marketsMu.Unlock()
	return s.live
}

// accountVenue binds an account of the session's run configuration to its broker session (ensureVenues first).
func (s *explicitEntrySession) accountVenue(cfg *config.Config, account string) (*accountVenue, *errs.Error) {
	markets := s.liveMarkets()
	if markets == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "account %s: the venue sessions are not created", account)
	}
	return resolveAccountVenue(cfg, markets, account)
}

// accountMarkets is the market set of the runtime of ONE execution account (accountMarketsView).
func (s *explicitEntrySession) accountMarkets(venue *accountVenue) *exg.Markets {
	markets := s.liveMarkets()
	if markets == nil || venue == nil {
		return nil
	}
	return accountMarketsView(markets, venue)
}

// loadMarketVenues loads what the instrument master knows of every venue of the markets into the query's
// catalog.
func loadMarketVenues(q *storage.Queries, markets *exg.Markets) *errs.Error {
	for _, venue := range marketVenueIDs(markets) {
		if err := catalog.On(q).LoadVenue(venue); err != nil {
			return err
		}
	}
	return nil
}

// marketVenueIDs lists the distinct venue ids of the markets: data venues first, in label order.
func marketVenueIDs(markets *exg.Markets) []string {
	return venueIDsOf(markets.List())
}

// venueIDsOf lists the distinct data and trading venue ids of the markets, in market order.
func venueIDsOf(markets []*exg.MarketCtx) []string {
	var ids []string
	for _, market := range markets {
		for _, id := range []string{market.DataVenueID(), market.TradeVenueID()} {
			if id != "" && !slices.Contains(ids, id) {
				ids = append(ids, id)
			}
		}
	}
	return ids
}

// configVenueIDs is marketVenueIDs for a configuration (commands that work on storage without venue sessions).
func configVenueIDs(cfg *config.Config) []string {
	var ids []string
	if cfg == nil {
		return nil
	}
	for _, label := range cfg.MarketLabels() {
		for _, id := range []string{cfg.Markets[label].DataVenue(), cfg.Markets[label].TradeVenue()} {
			if id != "" && !slices.Contains(ids, id) {
				ids = append(ids, id)
			}
		}
	}
	return ids
}

// instrumentsByDataVenue groups instruments by the data venue session of their market. An instrument no market
// of the runtime serves is an error: nothing can be downloaded for it.
func instrumentsByDataVenue(symbols *catalog.Catalog, items map[int32]*orm.Instrument) (map[banexg.BanExchange]map[int32]*orm.Instrument, []banexg.BanExchange, *errs.Error) {
	groups := make(map[banexg.BanExchange]map[int32]*orm.Instrument)
	var order []banexg.BanExchange
	sids := make([]int32, 0, len(items))
	for sid := range items {
		sids = append(sids, sid)
	}
	slices.Sort(sids)
	for _, sid := range sids {
		exchange, err := symbols.DataExchange(items[sid])
		if err != nil {
			return nil, nil, err
		}
		if groups[exchange] == nil {
			groups[exchange] = make(map[int32]*orm.Instrument)
			order = append(order, exchange)
		}
		groups[exchange][sid] = items[sid]
	}
	return groups, order, nil
}
