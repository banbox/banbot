package adjusttest

import (
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
)

// adjSyncEnv is a runtime whose daily bars and downloaded ranges are held in memory.
type AdjSyncEnv struct {
	*AdjTestEnv
	Ins   *orm.Instrument
	Bars  []*banexg.Kline
	Known []orm.MSRange
	Reads int
}

// days sets daily bars from day `from` with the given closes and marks that stretch as downloaded.
func (e *AdjSyncEnv) Days(from int, closes ...float64) {
	e.Bars = ormtest.AdjTestBars(from, closes...)
	e.Known = []orm.MSRange{{Start: int64(from) * ormtest.AdjTestDay, Stop: int64(from+len(closes)) * ormtest.AdjTestDay}}
}

func StoredPoints(t *testing.T, q *storage.Queries, sid int32) []orm.AdjPoint {
	t.Helper()
	var out []orm.AdjPoint
	for _, row := range GetFactors(t, q, sid) {
		out = append(out, orm.AdjPoint{StartMS: row.StartMs, Factor: row.Factor, Share: row.Share, SubID: row.SubID})
	}
	return out
}
