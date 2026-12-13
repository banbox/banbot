package data

import (
	"cmp"
	"maps"
	"slices"

	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg/errs"
)

type IProvider interface {
	LoopMain() *errs.Error
	SubWarmPairs(items map[int32]map[string]int, delOther bool) *errs.Error
	UnSubPairs(sids ...int32) *errs.Error
	SetDirty()
}

// MarketLabelOf is the label of the market an instrument belongs to ("" outside every market).
func MarketLabelOf(symbols *ormCatalog.Catalog, ins *orm.Instrument) string {
	if market := symbols.MarketOf(ins); market != nil {
		return market.Label
	}
	return ""
}

// SidSymbol is the display symbol of an instrument id ("" when the catalog does not know it).
func SidSymbol(state *ormCatalog.Catalog, sid int32) string {
	if state != nil {
		if ins := state.BySID(sid); ins != nil {
			return ins.Symbol
		}
	}
	return ""
}

// SortedSids orders instrument ids by symbol then id: the legacy iteration order of the symbol-keyed
// registries (a symbol is unique inside one market), with the id as the tie-break between markets.
func SortedSids[V any](state *ormCatalog.Catalog, items map[int32]V) []int32 {
	sids := slices.Collect(maps.Keys(items))
	names := make(map[int32]string, len(sids))
	for _, sid := range sids {
		names[sid] = SidSymbol(state, sid)
	}
	slices.SortFunc(sids, func(a, b int32) int {
		if c := cmp.Compare(names[a], names[b]); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})
	return sids
}
