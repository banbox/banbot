package catalog

import (
	"slices"
	"strings"

	exgmarket "github.com/banbox/banbot/exg/market"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// PairLabelSep separates the market label from the symbol in a configured pair name: `us_stock@AAPL`.
const PairLabelSep = "@"

// SplitPairName splits a configured pair name into its market label and symbol. A name without a label, or one
// whose prefix is not the label of a bound market, is a plain symbol (label "").
func (s *Catalog) SplitPairName(name string) (label, symbol string) {
	name = strings.TrimSpace(name)
	idx := strings.Index(name, PairLabelSep)
	if idx <= 0 || idx == len(name)-1 {
		return "", name
	}
	if markets := s.Markets(); markets != nil && markets.Get(name[:idx]) != nil {
		return name[:idx], name[idx+1:]
	}
	return "", name
}

// JoinPairName writes a pair name: `label@symbol`, or the bare symbol when label is empty.
func JoinPairName(label, symbol string) string {
	if label == "" {
		return symbol
	}
	return label + PairLabelSep + symbol
}

// candidates returns the distinct instruments the markets list under symbol, in market (label) order, together
// with the label of the market that listed each one first.
func (s *Catalog) candidates(symbol string, markets []*exgmarket.MarketCtx) ([]*orm.Instrument, []string) {
	var items []*orm.Instrument
	var labels []string
	for _, market := range markets {
		item := s.lookupMarket(market, symbol)
		if item == nil || slices.ContainsFunc(items, func(it *orm.Instrument) bool { return it.ID == item.ID }) {
			continue
		}
		items = append(items, item)
		labels = append(labels, market.Label)
	}
	return items, labels
}

// Lookup returns the instrument a symbol names in the bound markets. market optionally names the market label(s)
// to look in. The same symbol may be an instrument of several markets (two sids): without a label that is an
// error naming the markets, and the caller passes the label (or writes `label@symbol` in the configuration).
// A catalog without bound markets looks the symbol up on its default venue.
func (s *Catalog) Lookup(symbol string, market ...string) (*orm.Instrument, *errs.Error) {
	if s == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "instrument catalog is required")
	}
	// SplitPairName gives an unlabelled name the label "": callers pass it through, so it means "no label".
	if len(market) == 1 && market[0] == "" {
		market = nil
	}
	markets := s.Markets()
	if markets.Len() == 0 {
		if len(market) > 0 {
			return nil, errs.NewMsg(core.ErrBadConfig, "no market is configured to resolve %s@%s", strings.Join(market, ","), symbol)
		}
		return s.resolveDefaultVenue(symbol)
	}
	if label, plain := s.SplitPairName(symbol); label != "" {
		market, symbol = []string{label}, plain
	}
	list := markets.List()
	if len(market) > 0 {
		list = make([]*exgmarket.MarketCtx, 0, len(market))
		for _, label := range market {
			ctx := markets.Get(label)
			if ctx == nil {
				return nil, errs.NewMsg(core.ErrBadConfig, "unknown market %q, markets are %s", label, strings.Join(markets.Labels(), ", "))
			}
			list = append(list, ctx)
		}
	}
	items, labels := s.candidates(symbol, list)
	switch len(items) {
	case 0:
		names := make([]string, 0, len(list))
		for _, ctx := range list {
			names = append(names, ctx.Label)
		}
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "%s is not an instrument of markets %s", symbol, strings.Join(names, ", "))
	case 1:
		return items[0], nil
	}
	return nil, errs.NewMsg(core.ErrInvalidSymbol, "symbol %s is ambiguous: markets %s; pass the market label (`label@%s` in configuration)",
		symbol, strings.Join(labels, ", "), symbol)
}

// MarketSymbolRef is one market's reading of a configured pair name.
type MarketSymbolRef struct {
	Market *exgmarket.MarketCtx
	Symbol string
}

// FindMarkets resolves a name written in the configuration in every bound market named by labels (none = all),
// in label order: a symbol, a short name expanded by the market's quote preference, or `label@name` to name one
// market. The same symbol in two markets yields one reference per market (two instruments).
func (s *Catalog) FindMarkets(name string, labels []string, prefer ...string) ([]MarketSymbolRef, *errs.Error) {
	if s == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "instrument catalog is required")
	}
	markets := s.Markets()
	if markets.Len() == 0 {
		return nil, errs.NewMsg(core.ErrBadConfig, "no market is configured to resolve %s", name)
	}
	if label, plain := s.SplitPairName(name); label != "" {
		if len(labels) > 0 && !slices.Contains(labels, label) {
			return nil, errs.NewMsg(core.ErrBadConfig, "%s names market %s, which is not one of the markets %s", name, label, strings.Join(labels, ", "))
		}
		name, labels = plain, []string{label}
	}
	var res []MarketSymbolRef
	var lastErr *errs.Error
	for _, market := range markets.List() {
		if len(labels) > 0 && !slices.Contains(labels, market.Label) {
			continue
		}
		symbol, err := s.MarketSymbol(market, name, prefer...)
		if err != nil {
			if lastErr == nil || strings.Contains(err.Short(), "ambiguous") {
				lastErr = err
			}
			continue
		}
		res = append(res, MarketSymbolRef{Market: market, Symbol: symbol})
	}
	if len(res) > 0 {
		return res, nil
	}
	if lastErr != nil && (len(labels) == 1 || markets.Len() == 1 || strings.Contains(lastErr.Short(), "ambiguous")) {
		return nil, lastErr
	}
	if len(labels) == 0 {
		labels = markets.Labels()
	}
	return nil, errs.NewMsg(core.ErrInvalidSymbol, "%s is not an instrument of markets %s", name, strings.Join(labels, ", "))
}

// ResolveNames turns configured pair names into instruments: each name is read in every market of labels (none =
// all), so a name listed by two markets yields two instruments. The result keeps name order, market order inside a
// name, and drops duplicate sids.
func (s *Catalog) ResolveNames(names []string, labels []string, prefer ...string) ([]*orm.Instrument, *errs.Error) {
	res := make([]*orm.Instrument, 0, len(names))
	seen := make(map[int32]bool, len(names))
	for _, name := range names {
		refs, err := s.FindMarkets(name, labels, prefer...)
		if err != nil {
			return nil, err
		}
		for _, ref := range refs {
			item := s.lookupMarket(ref.Market, ref.Symbol)
			if item == nil {
				return nil, errs.NewMsg(core.ErrInvalidSymbol, "%s is not an instrument of market %s", ref.Symbol, ref.Market.Label)
			}
			if !seen[item.ID] {
				seen[item.ID] = true
				res = append(res, item)
			}
		}
	}
	return res, nil
}

// ConfigPairName is the form a configured pair takes after ResolveConfigSymbols: the plain symbol when exactly one
// market lists it, else `label@symbol`.
func (s *Catalog) ConfigPairName(market *exgmarket.MarketCtx, symbol string) string {
	items, _ := s.candidates(symbol, s.Markets().List())
	if len(items) > 1 {
		return JoinPairName(market.Label, symbol)
	}
	return symbol
}

// PairName is the configured name of an instrument (ConfigPairName): its symbol, or `label@symbol` when several
// markets of the runtime list the symbol. An instrument no market serves is named by its symbol.
func (s *Catalog) PairName(ins *orm.Instrument) string {
	if ins == nil {
		return ""
	}
	if s == nil {
		return ins.Symbol
	}
	market := s.MarketFor(ins)
	if market == nil {
		return ins.Symbol
	}
	return s.ConfigPairName(market, ins.Symbol)
}

func (s *Catalog) resolveDefaultVenue(symbol string) (*orm.Instrument, *errs.Error) {
	if s.venue == "" {
		return nil, errs.NewMsg(core.ErrBadConfig, "instrument catalog has no default venue, cannot resolve %s", symbol)
	}
	if item := s.ResolveVenue(s.venue, symbol); item != nil {
		return item, nil
	}
	return nil, errs.NewMsg(core.ErrInvalidSymbol, "%s not exist in %d cache", symbol, s.SymbolCount())
}

// MarketForSID is MarketFor for a sid.
func (s *Catalog) MarketForSID(sid int32) *exgmarket.MarketCtx {
	return s.MarketFor(s.BySID(sid))
}

// SIDExchange returns the data venue of an instrument (MarketFor), nil when no market serves it.
func (s *Catalog) SIDExchange(sid int32) banexg.Venue {
	if market := s.MarketForSID(sid); market != nil {
		return market.DataExchange()
	}
	return nil
}

// SIDPaperExchange returns the paper-trading venue of an instrument (MarketFor), nil when no market serves it.
func (s *Catalog) SIDPaperExchange(sid int32) banexg.Venue {
	if market := s.MarketForSID(sid); market != nil {
		return market.PaperExchange()
	}
	return nil
}
