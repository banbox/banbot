package readmodeltest

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
)

// FutureBars is what SeedFutureBars wrote for the seeded future rb2601.
type FutureBars struct {
	Sid int32
	// Times are the 1d bar labels written, ascending; Closes the close of each.
	Times  []int64
	Closes []float64
}

// SeedFutureBars writes three closed 1d bars (closes 3800, 3850, 3900) of the seeded future rb2601 through the
// runtime's write path. Test code only.
func SeedFutureBars(ctx context.Context, t *testing.T, st *storage.Storage, seed *Seeded) *FutureBars {
	t.Helper()
	ins := seed.Catalog.Get(seed.Scope, "rb2601")
	if ins == nil {
		t.Fatal("the seeded future rb2601 is missing")
	}
	q, conn, err := st.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	wq := catalog.On(q).WithSeriesCatalog(seed.Catalog).WithKlineRuntimeOptions(storage.KlineRuntimeOptions{NowMS: time.Now().UnixMilli(), ClockValid: true, ConcurNum: 1})
	out := &FutureBars{Sid: ins.ID, Closes: []float64{3800, 3850, 3900}}
	base := time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC).UnixMilli()
	rows := ormtest.RealDBBarRows(ins, "1d", []int64{base, base + 86_400_000, 2*86_400_000 + base}, false)
	for i, row := range rows {
		row.Values["close"] = out.Closes[i]
		row.Values["open"], row.Values["high"], row.Values["low"] = out.Closes[i], out.Closes[i]+10, out.Closes[i]-10
		out.Times = append(out.Times, row.TimeMS)
	}
	if _, err := series.On(wq).Insert(ctx, series.InsertRequest{TimeFrame: "1d", Ins: ins, Rows: rows}); err != nil {
		t.Fatalf("write the future bars: %v", err)
	}
	return out
}
