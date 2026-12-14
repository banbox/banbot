package series

import (
	"context"
	"math/rand"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
)

// TestRealDBQuestBarColumnsFillOnly / TestRealDBTimescaleBarColumnsFillOnly: the retry write of an enrichment gap
// fills columns that are still NULL and never replaces a stored value (a value corrected by a user or stored by
// another writer survives), on a real server (see realdb_integration_test.go for the environment).
func TestRealDBQuestBarColumnsFillOnly(t *testing.T) {
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	realDBBarColumnsFillOnly(t, storage)
}

func TestRealDBTimescaleBarColumnsFillOnly(t *testing.T) {
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescaledb")
	realDBBarColumnsFillOnly(t, storage)
}

func realDBBarColumnsFillOnly(t *testing.T, storage *ormStorage.Storage) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	q, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	defer conn.Release()

	cal := ormtest.TestAShareCalendar(t, 20240101, 20241231)
	catalog := ormCatalog.NewCatalog()
	base := int32(1_200_000_000 + rand.New(rand.NewSource(time.Now().UnixNano())).Intn(800_000_000))
	run := ormtest.RealDBRunID()
	ins := catalogtest.TestBindCalendar(catalog, &orm.Instrument{ID: base, Scope: "XFO", Asset: banexg.AssetStock, Kind: orm.KindSpot,
		Symbol: "FO" + run + ".SH", Base: "FO", Quote: "CNY"}, "XFO"+run, cal)
	start, end := ormtest.TestCalMS(t, "Asia/Shanghai", "2024-04-03 09:30"), ormtest.TestCalMS(t, "Asia/Shanghai", "2024-04-03 15:00")
	var times []int64
	for _, bar := range ormtest.TestCalBars(cal, ormtest.TestMinMS, start, end) {
		times = append(times, bar.Time)
	}
	times = times[:10]
	rows := ormtest.RealDBBarRows(ins, "1m", times, false)
	for _, row := range rows { // stored without the fed columns: a gap
		for _, name := range []string{orm.FieldLimitUp, orm.FieldLimitDown, orm.FieldPreClose} {
			delete(row.Values, name)
		}
	}
	options := ormStorage.NewKlineRuntimeOptions(nil, nil, times[len(times)-1]+ormtest.TestMinMS, storage)
	options.Live = true
	sess := ormCatalog.On(q).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(options).
		WithExchange(&ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{ID: "fo"}})
	if n, err := On(sess).Insert(ctx, InsertRequest{TimeFrame: "1m", Ins: ins, Rows: rows, AggBig: true}); err != nil || n != int64(len(rows)) {
		t.Fatalf("insert: n=%d err=%v", n, err)
	}
	field, ok := ins.BarFamily().Field(orm.FieldLimitUp)
	if !ok {
		t.Fatal("stock family has no limit_up column")
	}
	fields := []*orm.BarField{field}
	values := func(from, to int, v float64) []*orm.DataSeries {
		var out []*orm.DataSeries
		for i := from; i < to; i++ {
			out = append(out, &orm.DataSeries{Sid: ins.ID, TimeMS: times[i], TimeFrame: "1m", Values: map[string]any{orm.FieldLimitUp: v}})
		}
		return out
	}
	if err := On(sess).updateBarColumns(ctx, ins, "1m", fields, values(0, 5, 11)); err != nil {
		t.Fatalf("first fill: %v", err)
	}
	// the second write covers every bar with another value: only the still-NULL ones may take it
	if err := On(sess).updateBarColumns(ctx, ins, "1m", fields, values(0, 10, 99)); err != nil {
		t.Fatalf("second fill: %v", err)
	}
	ormtest.RealDBEventually(t, "the filled limit_up values", func() bool {
		got, err := On(sess).Read(ctx, ReadRequest{Ins: ins, TimeFrame: "1m", Fields: []string{orm.FieldLimitUp}, StartMS: times[0], EndMS: times[9] + ormtest.TestMinMS})
		if err != nil || len(got) != 10 {
			return false
		}
		for i, row := range got {
			want := 99.0
			if i < 5 {
				want = 11
			}
			if !ormtest.RealDBSameValue(row.Values[orm.FieldLimitUp], want) {
				return false
			}
		}
		return true
	})
}
