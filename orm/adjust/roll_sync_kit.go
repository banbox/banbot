package adjust

import (
	"testing"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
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
	ins := orm.RollIns(id, symbol, expiry)
	ins.Asset = banexg.AssetFuture
	return catalog.TestBindCalendar(e.Catalog, ins, "XR-cal", e.Cal)
}

func (e *RollFakeEnv) Put(ins *orm.Instrument, from int, vals ...[3]float64) {
	e.Bars[ins.ID] = append(e.Bars[ins.ID], orm.RollBars(e.Days, from, vals...)...)
}

func (e *RollFakeEnv) Stored(t *testing.T) []orm.AdjPoint {
	t.Helper()
	return StoredPoints(t, e.Q, 100)
}
