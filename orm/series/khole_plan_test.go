package series

import (
	"context"
	"reflect"
	"testing"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// planBarGaps is the pure hole detection of UpdateKHoles on the always-open calendar.
func TestPlanBarGaps(t *testing.T) {
	const tf = int64(60_000)
	const m = tf // one bar
	cal := calendar.FullDay
	cases := []struct {
		name       string
		bars       []int64
		start, end int64
		now        int64
		holes      []orm.MSRange
		unaligned  [][2]int64
	}{
		{name: "contiguous bars", bars: []int64{2 * m, 3 * m, 4 * m}, start: 2 * m, end: 5 * m, now: 5 * m},
		{name: "leading and inner holes", bars: []int64{2 * m, 3 * m, 6 * m}, start: 1 * m, end: 7 * m, now: 7 * m,
			holes: []orm.MSRange{{Start: 1 * m, Stop: 2 * m}, {Start: 4 * m, Stop: 6 * m}}},
		{name: "trailing hole needs five bars behind the clock", bars: []int64{2 * m, 3 * m}, start: 2 * m, end: 30 * m, now: 40 * m,
			holes: []orm.MSRange{{Start: 4 * m, Stop: 30 * m}}},
		{name: "recent end is not a hole yet", bars: []int64{2 * m, 3 * m}, start: 2 * m, end: 30 * m, now: 6 * m},
		{name: "trailing hole stops at the last closed bar", bars: []int64{2 * m}, start: 2 * m, end: 100 * m, now: 20 * m,
			holes: []orm.MSRange{{Start: 3 * m, Stop: 19 * m}}},
		{name: "unaligned bar is reported, not a hole", bars: []int64{2 * m, 2*m + 30_000, 4 * m}, start: 2 * m, end: 5 * m, now: 5 * m,
			holes: []orm.MSRange{{Start: 3*m + 30_000, Stop: 4 * m}}, unaligned: [][2]int64{{2 * m, 2*m + 30_000}}},
	}
	for _, c := range cases {
		holes, unaligned := planBarGaps(cal, tf, c.bars, c.start, c.end, c.now)
		if !reflect.DeepEqual(holes, c.holes) || !reflect.DeepEqual(unaligned, c.unaligned) {
			t.Fatalf("%s:\n holes=%v unaligned=%v\nwant=%v %v", c.name, holes, unaligned, c.holes, c.unaligned)
		}
	}
}

func TestDropTinyHoles(t *testing.T) {
	const m = int64(60_000)
	holes := []orm.MSRange{{Start: 1 * m, Stop: 2 * m}, {Start: 5 * m, Stop: 9 * m}, {Start: 20 * m, Stop: 22 * m}}
	got := dropTinyHoles(calendar.FullDay, m, append([]orm.MSRange(nil), holes...), 2)
	if want := []orm.MSRange{{Start: 5 * m, Stop: 9 * m}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("holes of at most two bars kept: %v, want %v", got, want)
	}
	got = dropTinyHoles(calendar.FullDay, m, append([]orm.MSRange(nil), holes...), 0)
	if !reflect.DeepEqual(got, holes) {
		t.Fatalf("minHole 0 dropped holes: %v", got)
	}
}

// QuestDB WAL lag: an empty read of a window the in-process coverage already shows as has_data=true is a stale
// snapshot, so UpdateKHoles must not record has_data=false for it (the newer row would shadow the correct one
// for good). It reads the bars and writes nothing.
func TestUpdateKHolesSkipsStaleEmptyReadOnCoveredWindow(t *testing.T) {
	storage0 := storagetest.TestStorage(t, true)
	exs := ormtest.BarFamilyTestIns[orm.BarFamilyCrypto]
	catalog := ormCatalog.NewCatalog()
	catalog.Cache(exs)
	reads, writes := 0, 0
	db := &ormtest.VisibilityDBStub{
		QueryX: func(string, ...interface{}) (pgx.Rows, error) {
			reads++
			return ormtest.NewInterfaceRows(nil), nil
		},
		ExecX: func(string, ...interface{}) (pgconn.CommandTag, error) {
			writes++
			return pgconn.CommandTag{}, nil
		},
	}
	q := ormCatalog.On(storage0.NewQueries(db)).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(storagetest.TestKlineOptions(storage0))
	key := srangesCacheKey{sid: exs.ID, tbl: exs.BarTable("1m"), timeframe: "1m"}
	On(q).sranges().replaceWindow(key, 60_000, 600_000, []srangeSpan{{StartMs: 60_000, StopMs: 600_000, HasData: true}})
	if err := On(q).UpdateKHoles(context.Background(), exs.ID, "1m", 60_000, 600_000, false); err != nil {
		t.Fatal(err)
	}
	if reads != 1 || writes != 0 {
		t.Fatalf("reads=%d writes=%d, want the bar read and no write", reads, writes)
	}
}
