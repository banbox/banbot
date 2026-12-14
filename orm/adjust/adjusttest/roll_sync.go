package adjusttest

import (
	"testing"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banexg"
)

type RollFakeEnv struct {
	*AdjTestEnv
	Cal  *calendar.Calendar
	Cont *orm.Instrument
	Days []int64
	Bars map[int32][]orm.RollBar
}

func (e *RollFakeEnv) Contract(id int32, symbol, expiry string) *orm.Instrument {
	ins := ormtest.RollIns(id, symbol, expiry)
	ins.Asset = banexg.AssetFuture
	return catalogtest.TestBindCalendar(e.Catalog, ins, "XR-cal", e.Cal)
}

func (e *RollFakeEnv) Put(ins *orm.Instrument, from int, vals ...[3]float64) {
	e.Bars[ins.ID] = append(e.Bars[ins.ID], ormtest.RollBars(e.Days, from, vals...)...)
}

func (e *RollFakeEnv) Stored(t *testing.T) []orm.AdjPoint {
	t.Helper()
	return StoredPoints(t, e.Q, 100)
}
