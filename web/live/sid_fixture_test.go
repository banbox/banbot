package live

import (
	"sync/atomic"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/strat"
)

var testSidSeq atomic.Int32

// testJobKey is the job key of pair in the timeframe tf: the instrument is registered in symbols (venue scope)
// the first time the pair is named, so one pair always maps to one sid.
func testJobKey(symbols *catalog.Catalog, scope, pair, tf string) strat.EnvKey {
	ins := symbols.Get(scope, pair)
	if ins == nil {
		ins = &orm.Instrument{ID: 1000 + testSidSeq.Add(1), Scope: scope, Kind: orm.KindSpot, Symbol: pair, Base: pair, Quote: "USD"}
		symbols.Cache(ins)
	}
	return strat.Key(ins, tf)
}
