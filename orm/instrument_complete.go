package orm

import (
	"context"
	"slices"

	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// factless reports whether a version carries identity and listing state only: no venue has described the
// instrument yet. That is a row carried over from the former exsymbol catalog, with or without the currencies
// derived from its symbol (symbolCurrencies). Such a row is completed by the first venue table that lists it.
func (s *Instrument) factless() bool {
	if s == nil {
		return false
	}
	bare := &Instrument{Symbol: s.Symbol, Scope: s.Scope, Asset: s.Asset, Kind: s.Kind, Inverse: s.Inverse,
		Base: s.Base, Quote: s.Quote, Settle: s.Settle, ListMs: s.ListMs, DelistMs: s.DelistMs,
		UnderlyingSid: s.UnderlyingSid, RuleOverrides: s.RuleOverrides, Combined: s.Combined, AggRules: s.AggRules}
	return s.SameFacts(bare)
}

// symbolCurrencies returns a copy of ins with the base, quote and settle currencies its symbol names, for an
// instrument no venue table describes any more (delisted before the master learned its facts). The symbol is
// read by the venue's own parser when the adapter has one, else as a unified banexg symbol
// (exgvenue.ResolveRuntimePriceSymbol); a contract whose symbol names no settle currency settles in its quote
// currency, an inverse one in its base currency. nil = the symbol names no currency pair.
func symbolCurrencies(exchange banexg.BanExchange, ins *Instrument) *Instrument {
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
	exchange banexg.BanExchange, all banexg.MarketMap, add bool, report *MarketSyncReport,
) *errs.Error {
	info := exchange.Info()
	symbols := make([]string, 0, len(all))
	for symbol := range all {
		symbols = append(symbols, symbol)
	}
	slices.Sort(symbols)
	var adds, fills []*Instrument
	var aliases []*SymbolAlias
	for _, symbol := range symbols {
		want, insErr := NewInstrument(venueID, info, all[symbol])
		if insErr != nil || !market.Accepts(want.Asset, want.Kind, want.Quote, want.Settle) {
			continue
		}
		cur := s.Get(want.Scope, want.Symbol)
		if cur == nil {
			cur = s.ByAlias(venueID, want.Symbol)
		}
		if cur == nil {
			if add {
				adds = append(adds, want)
			}
			continue
		}
		if !cur.factless() {
			continue
		}
		merged := mergeVenueFacts(cur, want)
		if merged.SameFacts(cur) {
			continue
		}
		if other := s.Get(merged.Scope, merged.Symbol); other != nil && other.ID != cur.ID {
			log.Warn("instrument without facts not completed: its identity belongs to another sid",
				zap.Int32("sid", cur.ID), zap.String("key", merged.Key()), zap.Int32("owner", other.ID))
			continue
		}
		fills = append(fills, merged)
		aliases = append(aliases, &SymbolAlias{Sid: cur.ID, Source: venueID, RawID: want.Symbol})
	}
	stored := s.ListVenue(venueID)
	sids := make([]int32, 0, len(stored))
	for sid := range stored {
		sids = append(sids, sid)
	}
	slices.Sort(sids)
	for _, sid := range sids {
		cur := stored[sid]
		if cur.Quote != "" || all[cur.Symbol] != nil || !cur.factless() {
			continue
		}
		next := symbolCurrencies(exchange, cur)
		if next == nil || !market.Accepts(next.Asset, next.Kind, next.Quote, next.Settle) {
			continue
		}
		fills = append(fills, next)
	}
	added, completed := 0, 0
	if len(adds) > 0 {
		maxSID := s.MaxSID()
		if err := s.ensureVenueInstruments(venueID, adds); err != nil {
			return err
		}
		for _, item := range adds {
			if item.ID > maxSID {
				added++
			}
		}
		report.Added += added
	}
	if len(fills) > 0 {
		q, conn, err := s.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Release()
		// only rows the master holds get a version: an instrument a runtime cached without storing it is not
		// created here
		stored, readErr := storedVenueSIDs(ctx, q, venueID)
		if readErr != nil {
			return NewDbErr(core.ErrDbReadFail, readErr)
		}
		fills = slices.DeleteFunc(fills, func(item *Instrument) bool { return !stored[item.ID] })
		aliases = slices.DeleteFunc(aliases, func(a *SymbolAlias) bool { return !stored[a.Sid] })
		var saveErr error
		completed, saveErr = NewCatalogQueries(q.WithSeriesCatalog(s), s).SaveInstruments(ctx, fills)
		report.Completed += completed
		if saveErr != nil {
			return NewDbErr(core.ErrDbExecFail, saveErr)
		}
	}
	if err := s.saveAliases(aliases); err != nil {
		return err
	}
	if added > 0 || completed > 0 {
		report.Persisted = true
		log.Info("instrument master completed", zap.String("market", market.Label), zap.String("venue", venueID),
			zap.Int("added", added), zap.Int("completed", completed))
	}
	return nil
}

// storedVenueSIDs returns the sids of the instruments the stored master holds for a venue: scoped to it or
// aliased by it.
func storedVenueSIDs(ctx context.Context, q *Queries, venueID string) (map[int32]bool, error) {
	items, err := q.ListInstruments(ctx, venueID)
	if err != nil {
		return nil, err
	}
	aliases, err := q.ListAliases(ctx, venueID)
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
