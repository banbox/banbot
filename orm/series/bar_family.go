package series

import (
	"github.com/banbox/banbot/orm"
)

// barFamilyOf returns the family of a stored instrument id through the query's catalog; an instrument the
// catalog does not know is stored in the default family.
func (q Store) BarFamilyOf(sid int32) *orm.BarFamily {
	return q.SymbolByID(sid).BarFamily()
}

// barTable is the bar table of a stored instrument id for a stored timeframe (see barFamilyOf).
func (q Store) BarTable(sid int32, timeFrame string) string {
	return q.BarFamilyOf(sid).Table(timeFrame)
}

// groupSidsByFamily splits a sid set by bar family (cross-instrument operations run once per family table).
func (q Store) groupSidsByFamily(sids map[int32]bool) map[*orm.BarFamily]map[int32]bool {
	out := make(map[*orm.BarFamily]map[int32]bool)
	for sid, ok := range sids {
		if !ok {
			continue
		}
		fam := q.BarFamilyOf(sid)
		if out[fam] == nil {
			out[fam] = make(map[int32]bool)
		}
		out[fam][sid] = true
	}
	return out
}
