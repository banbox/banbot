package catalog

import (
	"context"
	"slices"

	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// symbolCurrencies returns a copy of ins with the base, quote and settle currencies its symbol names, for an
// instrument no venue table describes any more (delisted before the master learned its facts). The symbol is
// read by the venue's own parser when the adapter has one, else as a unified banexg symbol
// (exgvenue.ResolveRuntimePriceSymbol); a contract whose symbol names no settle currency settles in its quote
// currency, an inverse one in its base currency. nil = the symbol names no currency pair.
func symbolCurrencies(exchange banexg.Venue, ins *orm.Instrument) *orm.Instrument {
	parts, err := exgvenue.ResolveRuntimePriceSymbol(exchange, ins.Symbol)
	if err != nil || parts[0] == "" || parts[1] == "" {
		return nil
	}
	next := ins.Clone()
	next.Base, next.Quote, next.Settle = parts[0], parts[1], parts[2]
	if next.Settle == "" && next.IsContract() {
		next.Settle = next.Quote
		if next.Inverse {
			next.Settle = next.Base
		}
	}
	return next
}

// completeVenueMaster fills what the stored master lacks for one venue of a market, from the venue table the
// run loaded (all). It runs in every run mode, because it never replaces a stored fact:
//
//   - add: an instrument of the market the master does not know is stored with the venue's facts and alias (a
//     new database, an instrument listed since the last live sync);
//   - an instrument stored without facts (factless) that the table lists gets the venue's facts as a new version;
//     its sid, aggregation rules, list time and delist time stay;
//   - a factless instrument the table no longer lists gets the currencies its symbol names (symbolCurrencies), so
//     it still belongs to its market and its stored history can be replayed.
//
// Instruments that already have facts are left alone: refreshing them is SyncVenue's job on a live run.
func (s *Catalog) completeVenueMaster(ctx context.Context, market *exgmarket.MarketCtx, venueID string,
	exchange banexg.Venue, all banexg.MarketMap, add bool, report *MarketSyncReport,
) *errs.Error {
	plan := s.planVenueCompletion(ctx, market, venueID, exchange, all, add)
	return s.executeVenueCompletion(ctx, market.Label, venueID, plan, report)
}

// venueCompletion is what completeVenueMaster writes: instruments to add, factless instruments to give facts
// (as new versions) and the aliases of the latter.
type venueCompletion struct {
	adds, fills []*orm.Instrument
	aliases     []*orm.SymbolAlias
}

// planVenueCompletion decides from the catalog's in-memory view (storage is read only when a market type conflicts) what the venue table (all)
// adds to or completes in the master of venueID; add=false plans no additions.
func (s *Catalog) planVenueCompletion(ctx context.Context, market *exgmarket.MarketCtx, venueID string, exchange banexg.Venue,
	all banexg.MarketMap, add bool) venueCompletion {
	info := exchange.Info()
	symbols := make([]string, 0, len(all))
	for symbol := range all {
		symbols = append(symbols, symbol)
	}
	slices.Sort(symbols)
	var plan venueCompletion
	for _, symbol := range symbols {
		want, insErr := orm.NewInstrument(venueID, info, all[symbol])
		if insErr != nil || !market.Accepts(want.Asset, want.Kind, want.Inverse, want.Quote, want.Settle) {
			continue
		}
		cur := s.Get(want.Scope, want.Symbol)
		if cur == nil {
			cur = s.ByAlias(venueID, want.Symbol)
		}
		if cur == nil {
			if add {
				plan.adds = append(plan.adds, want)
			}
			continue
		}
		if !cur.Factless() {
			continue
		}
		merged := mergeVenueFacts(cur, want, s.storedSeries(ctx, nil))
		if merged.SameFacts(cur) {
			continue
		}
		if other := s.Get(merged.Scope, merged.Symbol); other != nil && other.ID != cur.ID {
			log.Warn("instrument without facts not completed: its identity belongs to another sid",
				zap.Int32("sid", cur.ID), zap.String("key", merged.Key()), zap.Int32("owner", other.ID))
			continue
		}
		plan.fills = append(plan.fills, merged)
		plan.aliases = append(plan.aliases, &orm.SymbolAlias{Sid: cur.ID, Source: venueID, RawID: want.Symbol})
	}
	stored := s.ListVenue(venueID)
	sids := make([]int32, 0, len(stored))
	for sid := range stored {
		sids = append(sids, sid)
	}
	slices.Sort(sids)
	for _, sid := range sids {
		cur := stored[sid]
		if cur.Quote != "" || all[cur.Symbol] != nil || !cur.Factless() {
			continue
		}
		next := symbolCurrencies(exchange, cur)
		if next == nil || !market.Accepts(next.Asset, next.Kind, next.Inverse, next.Quote, next.Settle) {
			continue
		}
		plan.fills = append(plan.fills, next)
	}
	return plan
}

// executeVenueCompletion writes a venueCompletion: additions first, then the fills of rows the stored master
// holds (an instrument a runtime cached without storing it is not created here) and the aliases.
func (s *Catalog) executeVenueCompletion(ctx context.Context, label, venueID string, plan venueCompletion,
	report *MarketSyncReport) *errs.Error {
	added, completed := 0, 0
	if len(plan.adds) > 0 {
		maxSID := s.MaxSID()
		if err := s.EnsureVenueInstruments(ctx, venueID, plan.adds); err != nil {
			return err
		}
		for _, item := range plan.adds {
			if item.ID > maxSID {
				added++
			}
		}
		report.Added += added
	}
	aliases := plan.aliases
	if len(plan.fills) > 0 {
		q, conn, err := s.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Release()
		stored, readErr := storedVenueSIDs(ctx, q, venueID)
		if readErr != nil {
			return storage.NewDbErr(core.ErrDbReadFail, readErr)
		}
		fills := slices.DeleteFunc(plan.fills, func(item *orm.Instrument) bool { return !stored[item.ID] })
		aliases = slices.DeleteFunc(aliases, func(a *orm.SymbolAlias) bool { return !stored[a.Sid] })
		var saveErr error
		completed, saveErr = NewCatalogQueries(On(q).WithSeriesCatalog(s), s).SaveInstruments(ctx, fills)
		report.Completed += completed
		if saveErr != nil {
			return storage.NewDbErr(core.ErrDbExecFail, saveErr)
		}
	}
	if err := s.saveAliases(ctx, aliases); err != nil {
		return err
	}
	if added > 0 || completed > 0 {
		report.Persisted = true
		log.Info("instrument master completed", zap.String("market", label), zap.String("venue", venueID),
			zap.Int("added", added), zap.Int("completed", completed))
	}
	return nil
}

// storedVenueSIDs returns the sids of the instruments the stored master holds for a venue: scoped to it or
// aliased by it.
func storedVenueSIDs(ctx context.Context, q *storage.Queries, venueID string) (map[int32]bool, error) {
	items, err := On(q).ListInstruments(ctx, venueID)
	if err != nil {
		return nil, err
	}
	aliases, err := On(q).ListAliases(ctx, venueID)
	if err != nil {
		return nil, err
	}
	sids := make(map[int32]bool, len(items)+len(aliases))
	for _, item := range items {
		sids[item.ID] = true
	}
	for _, a := range aliases {
		sids[a.Sid] = true
	}
	return sids, nil
}
