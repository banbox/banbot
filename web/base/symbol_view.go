package base

import (
	"cmp"
	"slices"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg/errs"
)

// SymbolView is the instrument shape the HTTP API serves: the identity of the instrument (sid, symbol, listing
// scope, asset class, kind), the label of the runtime market it belongs to (empty when it is outside every
// market) and the data venue it is reached through.
type SymbolView struct {
	SID      int32  `json:"sid"`
	Symbol   string `json:"symbol"`
	Scope    string `json:"scope"`
	Asset    string `json:"asset"`
	Kind     string `json:"kind"`
	Market   string `json:"market"`
	Venue    string `json:"venue"`
	Combined bool   `json:"combined"`
	ListMs   int64  `json:"list_ms"`
	DelistMs int64  `json:"delist_ms"`
	AggRules string `json:"agg_rules"`
}

// MarketLabel names the runtime market an instrument belongs to, "" when no market of the runtime lists it.
func MarketLabel(catalog *ormCatalog.Catalog, ins *orm.Instrument) string {
	if market := catalog.MarketOf(ins); market != nil {
		return market.Label
	}
	return ""
}

// NewSymbolView renders ins for the API; nil stays nil.
func NewSymbolView(catalog *ormCatalog.Catalog, ins *orm.Instrument) *SymbolView {
	if ins == nil {
		return nil
	}
	return &SymbolView{SID: ins.ID, Symbol: ins.Symbol, Scope: ins.Scope, Asset: ins.Asset, Kind: ins.Kind,
		Market: MarketLabel(catalog, ins), Venue: catalog.VenueOf(ins),
		Combined: ins.Combined, ListMs: ins.ListMs, DelistMs: ins.DelistMs, AggRules: ins.AggRules}
}

// SymbolViewMap renders a symbol-keyed instrument map for the API; nil stays nil.
func SymbolViewMap(catalog *ormCatalog.Catalog, items map[string]*orm.Instrument) map[string]*SymbolView {
	if items == nil {
		return nil
	}
	out := make(map[string]*SymbolView, len(items))
	for key, ins := range items {
		out[key] = NewSymbolView(catalog, ins)
	}
	return out
}

// InstrumentRef is how a request names one instrument: its sid, or a symbol that is looked up in the market
// with the given label, else in every market of the runtime (label order).
type InstrumentRef struct {
	SID    int32  `query:"sid" json:"sid"`
	Market string `query:"market" json:"market"`
	Symbol string `query:"symbol" json:"symbol"`
}

// ResolveInstrument returns the instrument a request names. A symbol is the canonical symbol of the instrument
// or its display name (Instrument.ToShort).
func ResolveInstrument(catalog *ormCatalog.Catalog, ref InstrumentRef) (*orm.Instrument, *errs.Error) {
	if catalog == nil {
		return nil, errs.NewMsg(errs.CodeParamRequired, "runtime symbol state is required")
	}
	if ref.SID > 0 {
		if ins := catalog.BySID(ref.SID); ins != nil {
			return ins, nil
		}
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "sid %d is not in the instrument catalog", ref.SID)
	}
	if ref.Symbol == "" {
		return nil, errs.NewMsg(errs.CodeParamRequired, "`sid` or `symbol` is required")
	}
	markets := catalog.Markets()
	if ref.Market != "" {
		market := markets.Get(ref.Market)
		if market == nil {
			return nil, errs.NewMsg(errs.CodeParamInvalid, "market %q is not a market of this runtime", ref.Market)
		}
		ins, err := catalog.ResolveIn(market, ref.Symbol)
		if err != nil {
			if short := shortNamed(catalog.ListMarket(market), ref.Symbol); short != nil {
				return short, nil
			}
		}
		return ins, err
	}
	ins, err := catalog.Resolve(ref.Symbol)
	if err == nil {
		return ins, nil
	}
	for _, market := range markets.List() {
		if short := shortNamed(catalog.ListMarket(market), ref.Symbol); short != nil {
			return short, nil
		}
	}
	return nil, err
}

// shortNamed returns the instrument with the lowest sid whose display name is short.
func shortNamed(items map[int32]*orm.Instrument, short string) *orm.Instrument {
	var found *orm.Instrument
	for _, item := range items {
		if item.ToShort() == short && (found == nil || item.ID < found.ID) {
			found = item
		}
	}
	return found
}

// listInstruments returns the instruments of the runtime's markets (one market when label is set) ordered by
// market label, then symbol. A catalog without markets lists its default venue.
func listInstruments(catalog *ormCatalog.Catalog, label string) ([]*orm.Instrument, *errs.Error) {
	markets := catalog.Markets()
	var out []*orm.Instrument
	if label != "" {
		market := markets.Get(label)
		if market == nil {
			return nil, errs.NewMsg(errs.CodeParamInvalid, "market %q is not a market of this runtime", label)
		}
		for _, ins := range catalog.ListMarket(market) {
			out = append(out, ins)
		}
	} else if markets.Len() > 0 {
		for _, ins := range catalog.ListVenue("") {
			if catalog.MarketOf(ins) != nil {
				out = append(out, ins)
			}
		}
	} else if venue := catalog.Venue(); venue != "" {
		for _, ins := range catalog.ListVenue(venue) {
			out = append(out, ins)
		}
	}
	slices.SortFunc(out, func(a, b *orm.Instrument) int {
		return cmp.Or(cmp.Compare(MarketLabel(catalog, a), MarketLabel(catalog, b)), cmp.Compare(a.Symbol, b.Symbol), cmp.Compare(a.ID, b.ID))
	})
	return out, nil
}
