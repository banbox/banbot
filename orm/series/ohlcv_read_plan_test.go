package series

import (
	"testing"

	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestLimitSeriesRows(t *testing.T) {
	rows := func(times ...int64) []*orm.DataSeries {
		out := make([]*orm.DataSeries, len(times))
		for i, ms := range times {
			out[i] = &orm.DataSeries{TimeMS: ms}
		}
		return out
	}
	times := func(rs []*orm.DataSeries) []int64 {
		out := make([]int64, len(rs))
		for i, r := range rs {
			out[i] = r.TimeMS
		}
		return out
	}
	in := rows(1, 2, 3, 4)
	if got := times(limitSeriesRows(in, 2, true)); len(got) != 2 || got[0] != 3 || got[1] != 4 {
		t.Fatalf("a reverse read keeps the newest rows: %v", got)
	}
	if got := times(limitSeriesRows(in, 2, false)); len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("a forward read keeps the oldest rows: %v", got)
	}
	if got := limitSeriesRows(in, 0, true); len(got) != 4 {
		t.Fatalf("limit 0 is unbounded: %d rows", len(got))
	}
	if got := limitSeriesRows(in, 9, false); len(got) != 4 {
		t.Fatalf("a limit above the length keeps all rows: %d", len(got))
	}
}

// Rows of a stored timeframe (no sub-timeframe) and empty reads are not resampled.
func TestResampleStoredRowsPassThrough(t *testing.T) {
	exs := ormtest.BarFamilyTestIns[orm.BarFamilyCrypto]
	rows := []*orm.DataSeries{{TimeMS: 60_000}}
	got, err := resampleStoredRows(exs, "1m", "", rows, 60_000, exs.Calendar())
	if err != nil || len(got) != 1 || got[0] != rows[0] {
		t.Fatalf("stored timeframe rows changed: %v %v", got, err)
	}
	if got, err = resampleStoredRows(exs, "5m", "1m", nil, 300_000, exs.Calendar()); err != nil || got != nil {
		t.Fatalf("an empty read is resampled: %v %v", got, err)
	}
}

// planStoredRead resolves the table window without reading the database: the end is capped at the bar the clock
// is in when the unfinished bar is asked for.
func TestPlanStoredReadWindow(t *testing.T) {
	storage0 := storagetest.TestStorage(t, true)
	exs := ormtest.BarFamilyTestIns[orm.BarFamilyCrypto]
	catalog := ormCatalog.NewCatalog()
	catalog.Cache(exs)
	// A double that panics on any call proves the plan does not touch the database.
	q := ormCatalog.On(storage0.NewQueries(&ormtest.VisibilityDBStub{})).WithSeriesCatalog(catalog).
		WithKlineRuntimeOptions(storagetest.TestKlineOptions(storage0))
	const min = int64(60_000)
	now := int64(1_700_000_000_000)
	clockBar := now / min * min
	start := clockBar - 100*min

	plan, err := On(q).planStoredRead(ReadRequest{Ins: exs, TimeFrame: "1m", StartMS: start, EndMS: start + 10*min}, false)
	if err != nil {
		t.Fatal(err)
	}
	if plan.empty || plan.startMs != start || plan.finishEndMS != start+10*min || plan.unFinishMS != 0 || plan.boundedReverse ||
		plan.tfMSecs != min || len(plan.fields) == 0 {
		t.Fatalf("past window plan = %+v", plan)
	}

	plan, err = On(q).planStoredRead(ReadRequest{Ins: exs, TimeFrame: "1m", StartMS: start, EndMS: now + 3600_000, WithUnfinished: true}, true)
	if err != nil {
		t.Fatal(err)
	}
	if plan.unFinishMS != clockBar || plan.finishEndMS != clockBar || !plan.boundedReverse {
		t.Fatalf("unfinished plan = %+v, want the end capped at the clock bar %d", plan, clockBar)
	}
}
