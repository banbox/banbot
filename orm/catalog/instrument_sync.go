package catalog

import (
	"context"
	"slices"
	"strings"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// SyncOptions tunes Catalog.SyncVenue.
type SyncOptions struct {
	// Markets are the venue's markets to sync; nil = every market the venue has loaded (LoadMarkets(false)).
	Markets banexg.MarketMap
	// Covers says for which of the venue's instruments Markets is authoritative: one of them that Markets does
	// not contain is marked delisted. nil = all of them. Set it when Markets is a subset of the venue (one
	// market type, one product), or instruments outside the subset would be delisted.
	Covers func(*orm.Instrument) bool
	// KeepFacts leaves the facts of instruments the master already knows untouched: the venue only contributes
	// identity (new instruments, its aliases) and listing state. Use it for a venue that is not the authority
	// for an instrument's rules (a data vendor beside a broker), so two venues do not rewrite each other's facts.
	KeepFacts bool
	// KeepCalendar keeps the calendar id and time zone the master already has for a known instrument while the
	// venue's other facts are merged: the venue is the rule authority (a broker), the calendar came from the
	// data venue.
	KeepCalendar bool
	// Account, when set, also loads the venue's leverage brackets for that account (default brackets without
	// credentials or with a configured market snapshot).
	Account string
	// MarketSnapshot marks a venue whose markets come from a configured historical snapshot: its leverage
	// brackets are the defaults, never fetched.
	MarketSnapshot bool
	NowMS          int64 // delist time of instruments the venue stopped listing; 0 = now
}

// SyncReport counts what a sync changed.
type SyncReport struct {
	Added    int // instruments new to the master
	Updated  int // instruments with a new version because a fact changed
	Delisted int // instruments the venue stopped listing
	Relisted int // stale delist times cleared
	Aliased  int // venue aliases written
	Linked   int // options whose underlying sid was resolved and stored
	// Completed counts instruments stored without facts (rows carried over from the former exsymbol catalog)
	// that got them: from the venue table, or their currencies from the symbol when the venue dropped them.
	Completed int
}

// mergeVenueFacts returns cur updated with the facts a venue reports as want. Fields the master owns survive:
// identity (ID, Ver), AggRules, RuleOverrides, a known list time, and the delist time when the venue reports no
// expiry (clearing a stale delist time is listingEdits' decision).
func mergeVenueFacts(cur, want *orm.Instrument, stored func(sid int32) bool) *orm.Instrument {
	// The market type of a sid with stored series never changes: that history is of its market. A sid without any
	// may be corrected, and so may a factless row that defaulted to spot under a contract's symbol.
	if (cur.Kind != want.Kind || cur.Inverse != want.Inverse) &&
		!(cur.Factless() && cur.Kind == orm.KindSpot && strings.Contains(cur.Symbol, ":")) &&
		stored != nil && stored(cur.ID) {
		log.Warn("venue reports another market type for an instrument with stored series, its facts are ignored",
			zap.Int32("sid", cur.ID), zap.String("key", cur.Key()), zap.String("kind", cur.Kind),
			zap.String("venue_kind", want.Kind))
		return keepMarketFacts(cur, want)
	}
	next := want.Clone()
	next.ID, next.Ver = cur.ID, cur.Ver
	next.AggRules, next.RuleOverrides = cur.AggRules, cur.RuleOverrides
	if cur.ListMs > 0 {
		next.ListMs = cur.ListMs
	}
	if next.DelistMs == 0 {
		next.DelistMs = cur.DelistMs
	}
	if next.UnderlyingSid == 0 {
		next.UnderlyingSid = cur.UnderlyingSid
	}
	if next.CalendarID == "" {
		next.CalendarID, next.TZ = cur.CalendarID, cur.TZ
	}
	return next
}

// keepMarketFacts answers a venue that reports another market under cur's symbol: trading rules, fees, contract
// terms, listing and status all belong to a market, so cur keeps them. Only what does not depend on the market type
// is filled where cur has nothing.
func keepMarketFacts(cur, want *orm.Instrument) *orm.Instrument {
	next := cur.Clone()
	if next.Asset == "" {
		next.Asset = want.Asset
	}
	if next.Base == "" {
		next.Base = want.Base
	}
	if next.Quote == "" {
		next.Quote = want.Quote
	}
	if next.CalendarID == "" {
		next.CalendarID, next.TZ = want.CalendarID, want.TZ
	}
	return next
}

// storedSeries reports whether a sid has any recorded series coverage. Without storage nothing is stored; a
// failed read counts as stored, so that a type never changes on doubt. q may be nil.
func (s *Catalog) storedSeries(ctx context.Context, q *storage.Queries) func(sid int32) bool {
	return func(sid int32) bool {
		store := s.Storage()
		if store == nil {
			return false
		}
		if q == nil {
			own, conn, err := s.Conn(ctx)
			if err != nil {
				log.Warn("cannot read stored series of an instrument", zap.Int32("sid", sid), zap.String("err", err.Short()))
				return true
			}
			defer conn.Release()
			q = own
		}
		var num int64
		if err := q.DB.QueryRow(ctx, catalogBackendOf(store).SeriesCountSQL(), sid).Scan(&num); err != nil {
			log.Warn("cannot read stored series of an instrument", zap.Int32("sid", sid), zap.Error(err))
			return true
		}
		return num > 0
	}
}

// listingEdits returns the catalog rows whose delist time no longer matches the
// venue's market table: symbols the venue stopped returning are marked as
// delisted, and a delist mark is cleared once the venue lists the symbol as
// tradable again. Without the second case a symbol that was missing or inactive
// in one market snapshot would stay cut off from downloads and feeds forever.
// Rows for which covers is false are not the market table's to judge.
func listingEdits(rows map[int32]*orm.Instrument, covers func(*orm.Instrument) bool, markets banexg.MarketMap, nowMS int64) []*orm.Instrument {
	var edits []*orm.Instrument
	for _, exs := range rows {
		if covers != nil && !covers(exs) {
			continue
		}
		market, listed := markets[exs.Symbol]
		delistMS := exs.DelistMs
		if delistMS == 0 && !listed {
			delistMS = nowMS
		} else if delistMS > 0 && listed && market.Active && market.Expiry == 0 {
			delistMS = 0
			log.Warn("symbol is tradable again, clear its delist time", zap.Int32("sid", exs.ID),
				zap.String("scope", exs.Scope), zap.String("symbol", exs.Symbol))
		}
		if delistMS != exs.DelistMs {
			item := exs.Clone()
			item.DelistMs = delistMS
			edits = append(edits, item)
		}
	}
	return edits
}

// registrationMarkets is the market set a sync registers: the venue's current markets, plus, when a market
// snapshot is configured, every snapshot market of the venue's market type (inactive ones included, so a
// back-test keeps the identity of instruments that have since stopped trading).
func registrationMarkets(exInfo *banexg.ExgInfo, all, current banexg.MarketMap, includeSnapshot bool) banexg.MarketMap {
	if !includeSnapshot {
		return current
	}
	for symbol, market := range all {
		if market.Type == exInfo.MarketType {
			current[symbol] = market
		}
	}
	return current
}

// ensureVenueInstruments registers the instruments a venue reports (wants, built by NewInstrument) for a
// runtime: unknown ones are added to the master with all their facts, and every one gets the venue's alias.
// Facts of known instruments are refreshed in the catalog only; a new stored version is SyncVenue's job (a
// back-test must not rewrite the master from a historical market snapshot). On return each element of wants is
// the catalog's snapshot of the instrument.
func (s *Catalog) EnsureVenueInstruments(ctx context.Context, venue string, wants []*orm.Instrument) *errs.Error {
	if s.SymbolCount() == 0 {
		// load what the master knows about the venue without inserting anything
		if err := s.EnsureInstruments(ctx, nil, venue); err != nil {
			return err
		}
	}
	fresh := make([]*orm.Instrument, len(wants))
	for i, want := range wants {
		fresh[i] = want.Clone()
	}
	unknown := func() []*orm.Instrument {
		adds := make([]*orm.Instrument, 0, len(wants))
		for _, want := range wants {
			if s.ByAlias(venue, want.Symbol) == nil {
				adds = append(adds, want)
			}
		}
		return adds
	}
	adds := unknown()
	if len(adds) > 0 {
		// the catalog may hold other venues only: read this venue's aliases before taking anything for new
		if err := s.loadScopes(ctx, venue); err != nil {
			return err
		}
		adds = unknown()
	}
	// instruments the venue's alias already resolves keep their sid even when the venue now reports another scope
	if len(adds) > 0 {
		if err := s.EnsureInstruments(ctx, adds, venue); err != nil {
			return err
		}
	}
	aliases := make([]*orm.SymbolAlias, 0, len(wants))
	for i, want := range fresh {
		cur := s.ByAlias(venue, want.Symbol)
		if cur == nil {
			cur = s.Get(want.Scope, want.Symbol)
		}
		if cur == nil {
			return errs.NewMsg(core.ErrRunTime, "instrument %s was not registered", want.Key())
		}
		// the facts of an instrument whose market has a broker are the broker's (rule authority): a data venue
		// that registers it only contributes identity and its alias
		authority := true
		if market := s.MarketOf(cur); market != nil && market.TradeVenueID() != "" && market.TradeVenueID() != venue {
			authority = false
		}
		if merged := mergeVenueFacts(cur, want, s.storedSeries(ctx, nil)); authority && !merged.SameFacts(cur) {
			if err := s.publish(merged, nil); err != nil {
				return errs.New(core.ErrBadConfig, err)
			}
			cur = s.BySID(cur.ID)
		}
		*wants[i] = *cur.Clone()
		aliases = append(aliases, &orm.SymbolAlias{Sid: cur.ID, Source: venue, RawID: want.Symbol})
	}
	return s.saveAliases(ctx, aliases)
}

// loadScopes reads the stored instruments and aliases of the given scopes (venues) into the catalog.
func (s *Catalog) loadScopes(ctx context.Context, scopes ...string) *errs.Error {
	q, conn, err := s.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	q = On(q).WithSeriesCatalog(s)
	for _, scope := range scopes {
		if err := On(q).loadExgSymbols(ctx, s, scope); err != nil {
			return err
		}
	}
	return nil
}

func (s *Catalog) saveAliases(ctx context.Context, aliases []*orm.SymbolAlias) *errs.Error {
	todo := aliases[:0:0]
	for _, a := range aliases {
		if !s.hasAlias(a) {
			todo = append(todo, a)
		}
	}
	if len(todo) == 0 {
		return nil
	}
	q, conn, err := s.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	if err := NewCatalogQueries(On(q).WithSeriesCatalog(s), s).SaveAliases(ctx, todo); err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

// SyncVenue upserts the instrument master from a venue's markets, incrementally:
//
//   - a market the master does not know becomes a new instrument (a new sid) with every fact the venue reports;
//   - a known instrument gets a new version only when a persisted fact changed (not with KeepFacts);
//   - an instrument the venue stopped listing is marked delisted, and a stale delist time is cleared once the
//     venue lists the instrument as tradable again;
//   - every instrument gets the venue's alias (source = venue id, raw id = the venue's symbol).
//
// A market resolves to an existing instrument by (scope, symbol), scope being the listing MIC of a listed
// instrument: two venues that list the same instrument share its sid. Failing that, the venue's own alias for
// the symbol is followed, so an instrument keeps its sid when the venue starts to report its listing exchange.
func (s *Catalog) SyncVenue(ctx context.Context, venue banexg.Venue, opts SyncOptions) (*SyncReport, *errs.Error) {
	if s == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "instrument catalog is required")
	}
	if venue == nil || venue.Info() == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "venue is required")
	}
	info := venue.Info()
	markets := opts.Markets
	if markets == nil {
		var err *errs.Error
		if markets, err = venue.LoadMarkets(false, nil); err != nil {
			return nil, err
		}
	}
	nowMS := opts.NowMS
	if nowMS == 0 {
		nowMS = btime.UTCStamp()
	}
	wants, scopes, err := planVenueWants(info, markets)
	if err != nil {
		return nil, err
	}
	// load the venue's and the listing exchanges' stored instruments without inserting anything
	if err := s.EnsureInstruments(ctx, nil, scopes...); err != nil {
		return nil, err
	}
	report := &SyncReport{}
	added, err := s.registerUnknownVenueInstruments(ctx, info.ID, wants, scopes)
	if err != nil {
		return nil, err
	}
	report.Added = added
	q, conn, err := s.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	cq := NewCatalogQueries(On(q).WithSeriesCatalog(s), s)
	aliases, err := s.writeVenueFacts(ctx, cq, info.ID, wants, opts, report)
	if err != nil {
		return nil, err
	}
	before := len(s.Aliases(0))
	if err := cq.SaveAliases(ctx, aliases); err != nil {
		return nil, storage.NewDbErr(core.ErrDbExecFail, err)
	}
	// option -> underlying links: the raw id each option reports resolves to a sid once every instrument and
	// alias of the venue is registered
	for _, link := range s.UnderlyingLinks() {
		if !s.OnVenue(link, info.ID) {
			continue
		}
		if written, err := cq.SaveInstrument(ctx, link); err != nil {
			return nil, storage.NewDbErr(core.ErrDbExecFail, err)
		} else if written {
			report.Linked++
		}
	}
	report.Aliased = len(s.Aliases(0)) - before
	for _, edit := range listingEdits(s.ListVenue(info.ID), opts.Covers, markets, nowMS) {
		if err := cq.SetListMS(ctx, SetListMSParams{ID: edit.ID, ListMs: edit.ListMs, DelistMs: edit.DelistMs}); err != nil {
			return nil, storage.NewDbErr(core.ErrDbExecFail, err)
		}
		if edit.DelistMs == 0 {
			report.Relisted++
		} else {
			report.Delisted++
		}
	}
	if opts.Account != "" {
		initializeLeverageBrackets(venue, opts.Account, opts.MarketSnapshot)
	}
	return report, nil
}

// planVenueWants turns a venue's market table into the instruments it wants registered, in symbol order, and
// the scopes (the venue's own, then each listing exchange) they live in. It reads no storage.
func planVenueWants(info *banexg.ExgInfo, markets banexg.MarketMap) ([]*orm.Instrument, []string, *errs.Error) {
	symbols := make([]string, 0, len(markets))
	for symbol := range markets {
		symbols = append(symbols, symbol)
	}
	slices.Sort(symbols)
	wants := make([]*orm.Instrument, 0, len(symbols))
	scopes := []string{info.ID}
	for _, symbol := range symbols {
		want, err := orm.NewInstrument(info.ID, info, markets[symbol])
		if err != nil {
			return nil, nil, errs.New(core.ErrInvalidSymbol, err)
		}
		wants = append(wants, want)
		if !slices.Contains(scopes, want.Scope) {
			scopes = append(scopes, want.Scope)
		}
	}
	return wants, scopes, nil
}

// registerUnknownVenueInstruments adds the wanted instruments the master knows neither by (scope, symbol) nor
// by the venue's alias, and returns how many it added. A catalog that already held other venues was not loaded
// by the caller's scope load, so the stored instruments and aliases of the scopes are read before anything is
// taken for new.
func (s *Catalog) registerUnknownVenueInstruments(ctx context.Context, venueID string, wants []*orm.Instrument, scopes []string) (int, *errs.Error) {
	unknown := func() []*orm.Instrument {
		adds := make([]*orm.Instrument, 0)
		for _, want := range wants {
			if s.Get(want.Scope, want.Symbol) == nil && s.ByAlias(venueID, want.Symbol) == nil {
				adds = append(adds, want.Clone())
			}
		}
		return adds
	}
	adds := unknown()
	if len(adds) > 0 {
		if err := s.loadScopes(ctx, scopes...); err != nil {
			return 0, err
		}
		adds = unknown()
	}
	if len(adds) > 0 {
		if err := s.EnsureInstruments(ctx, adds, scopes...); err != nil {
			return 0, err
		}
	}
	return len(adds), nil
}

// planVenueFacts is the instrument version a sync stores for a known instrument: the venue's facts merged over
// cur, keeping the calendar of the master when asked to. ok is false when nothing persisted changed.
func planVenueFacts(cur, want *orm.Instrument, opts SyncOptions, stored func(int32) bool) (merged *orm.Instrument, ok bool) {
	merged = mergeVenueFacts(cur, want, stored)
	if opts.KeepCalendar && cur.CalendarID != "" {
		merged.CalendarID, merged.TZ = cur.CalendarID, cur.TZ
	}
	return merged, !merged.SameFacts(cur)
}

// writeVenueFacts stores a new version for every wanted instrument whose persisted facts changed (none with
// KeepFacts) and returns the venue aliases of all of them.
func (s *Catalog) writeVenueFacts(ctx context.Context, cq *CatalogQueries, venueID string, wants []*orm.Instrument, opts SyncOptions, report *SyncReport) ([]*orm.SymbolAlias, *errs.Error) {
	aliases := make([]*orm.SymbolAlias, 0, len(wants))
	for _, want := range wants {
		cur := s.Get(want.Scope, want.Symbol)
		if cur == nil {
			cur = s.ByAlias(venueID, want.Symbol)
		}
		if cur == nil {
			return nil, errs.NewMsg(core.ErrRunTime, "instrument %s was not registered", want.Key())
		}
		aliases = append(aliases, &orm.SymbolAlias{Sid: cur.ID, Source: venueID, RawID: want.Symbol})
		if opts.KeepFacts {
			continue
		}
		if merged, changed := planVenueFacts(cur, want, opts, s.storedSeries(ctx, cq.Queries)); changed {
			written, err := cq.SaveInstrument(ctx, merged)
			if err != nil {
				return nil, storage.NewDbErr(core.ErrDbExecFail, err)
			}
			if written {
				report.Updated++
			}
		}
	}
	return aliases, nil
}

// Register adds custom or abstract instruments to the master (a macro series, a synthetic basket, any data no
// venue lists) and returns the catalog's snapshots, sids assigned. An instrument without a Scope gets
// ScopeCustom; Asset defaults to crypto and Kind to spot like everywhere else, so set them for what the data is
// (an index: Asset banexg.AssetIndex). Registering an identity again is idempotent; when its facts differ a new
// version is written.
func (s *Catalog) Register(ctx context.Context, items ...*orm.Instrument) ([]*orm.Instrument, *errs.Error) {
	if s == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "instrument catalog is required")
	}
	wants := make([]*orm.Instrument, 0, len(items))
	scopes := make([]string, 0, 1)
	for _, item := range items {
		if item == nil || item.Symbol == "" {
			return nil, errs.NewMsg(core.ErrBadConfig, "instrument needs a symbol")
		}
		want := item.Clone()
		want.ID, want.Ver = 0, 0
		if want.Scope == "" {
			want.Scope = orm.ScopeCustom
		}
		want.Normalize()
		wants = append(wants, want)
		if !slices.Contains(scopes, want.Scope) {
			scopes = append(scopes, want.Scope)
		}
	}
	adds := make([]*orm.Instrument, len(wants))
	for i, want := range wants {
		adds[i] = want.Clone()
	}
	if err := s.EnsureInstruments(ctx, adds, scopes...); err != nil {
		return nil, err
	}
	var cq *CatalogQueries
	out := make([]*orm.Instrument, len(wants))
	for i, want := range wants {
		cur := s.Get(want.Scope, want.Symbol)
		if cur == nil {
			return nil, errs.NewMsg(core.ErrRunTime, "instrument %s was not registered", want.Key())
		}
		want.ID = cur.ID
		if !want.SameFacts(cur) {
			if cq == nil {
				q, conn, err := s.Conn(ctx)
				if err != nil {
					return nil, err
				}
				defer conn.Release()
				cq = NewCatalogQueries(On(q).WithSeriesCatalog(s), s)
			}
			if _, err := cq.SaveInstrument(ctx, want); err != nil {
				return nil, storage.NewDbErr(core.ErrDbExecFail, err)
			}
			cur = s.BySID(cur.ID)
		}
		out[i] = cur
	}
	return out, nil
}
