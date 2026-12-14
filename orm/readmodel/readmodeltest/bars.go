package readmodeltest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/calendarstore"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
)

// BarsSeeded is what SeedBars wrote for the seeded stock.
type BarsSeeded struct {
	Sid int32
	Ins *orm.Instrument // bound to the seeded calendar
	// Times are the 1m bar labels written, ascending: 60 bars at the start of each of three trading days.
	Times []int64
	// Rows are the rows as written (Values hold what was given; a missing or NULL column reads back by the family rules).
	Rows []*orm.DataSeries
	// DayStarts are the first bar label of each of the three days.
	DayStarts [3]int64
	// Ext is the extension column (not a column of the stock family) every row carries.
	Ext string
	// Unfinished is the bar cached as the unfinished 5m bar.
	Unfinished banexg.Kline
	// FactorFrom is the start of the single factor point written, Factor its cumulative factor.
	FactorFrom int64
	Factor     float64
}

// SeedBars writes, through the runtime's write paths, 1m bars of the seeded stock 600519.SH for the three
// trading days of the seeded calendar (with an extension column and the family's NULL/zero-fill semantics), a
// factor point, and an unfinished 5m bar. Test code only.
func SeedBars(ctx context.Context, t *testing.T, st *storage.Storage, seed *Seeded) *BarsSeeded {
	t.Helper()
	out := &BarsSeeded{Sid: seed.Sids["600519.SH"], Ext: ormtest.RealDBBarExt, FactorFrom: 0, Factor: 2}
	ins := &orm.Instrument{ID: out.Sid, Scope: seed.Scope, Symbol: "600519.SH", Asset: banexg.AssetStock, Kind: orm.KindSpot,
		CalendarID: seed.CalendarID, Base: "600519", Quote: "CNY"}
	cals := orm.NewCalendars(calendarstore.NewCalendarStore(st))
	deadline := time.Now().Add(30 * time.Second)
	for cals.Bind(ins); ins.Calendar().Full(); cals.Bind(ins) { // QuestDB shows the calendar rows asynchronously
		if time.Now().After(deadline) {
			t.Fatal("the seeded calendar did not become visible")
		}
		time.Sleep(100 * time.Millisecond)
	}
	out.Ins = ins

	q, conn, cerr := st.Conn(ctx)
	if cerr != nil {
		t.Fatal(cerr)
	}
	defer conn.Release()
	wq := catalog.On(q).WithSeriesCatalog(seed.Catalog).WithKlineRuntimeOptions(storage.KlineRuntimeOptions{NowMS: time.Now().UnixMilli(), ClockValid: true, ConcurNum: 1})
	extType := "double precision"
	if st.IsQuestDB() {
		extType = "double"
	}
	if !storagetest.RealDBTableColumns(t, ctx, q, orm.BarTable(orm.BarFamilyStock, "1m"))[out.Ext] {
		if _, err := q.DB.Exec(ctx, fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", orm.BarTable(orm.BarFamilyStock, "1m"), out.Ext, extType)); err != nil {
			t.Fatalf("add the extension column: %v", err)
		}
	}
	base := time.Date(2026, 1, 5, 1, 30, 0, 0, time.UTC).UnixMilli()
	for day, offset := range []int64{0, 86_400_000, 3 * 86_400_000} {
		out.DayStarts[day] = base + offset
		for i := range 60 {
			out.Times = append(out.Times, base+offset+int64(i)*60_000)
		}
	}
	out.FactorFrom = out.DayStarts[1]
	out.Rows = ormtest.RealDBBarRows(ins, "1m", out.Times, true)
	if _, err := series.On(wq).Insert(ctx, series.InsertRequest{TimeFrame: "1m", Ins: ins, Rows: out.Rows}); err != nil {
		t.Fatalf("write bars: %v", err)
	}
	if _, err := adjust.On(wq).AppendAdjFactors(ctx, out.Sid, []orm.AdjPoint{{StartMS: out.FactorFrom, Factor: out.Factor}}); err != nil {
		t.Fatalf("write factors: %v", err)
	}
	out.Unfinished = banexg.Kline{Time: out.DayStarts[2], Open: 1.5, High: 2.5, Low: 1.25, Close: 2, Volume: 7, Quote: 14, BuyVolume: 3, TradeNum: 9}
	if err := series.On(wq).SetUnfinish(ctx, out.Sid, "5m", out.DayStarts[2]+300_000, &out.Unfinished); err != nil {
		t.Fatalf("write the unfinished bar: %v", err)
	}
	return out
}
