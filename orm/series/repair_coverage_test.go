package series

import (
	"context"
	"math/rand"
	"reflect"
	"testing"
	"time"

	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
)

func TestRealDBTimescaleRepairCoverageReopensMissingRows(t *testing.T) {
	testutil.RequireIntegration(t)
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescaledb")
	realDBRepairReopens(t, storage)
}

func TestRealDBQuestRepairCoverageReopensMissingRows(t *testing.T) {
	testutil.RequireIntegration(t)
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	realDBRepairReopens(t, storage)
}

// Coverage that claims rows the table does not hold is rebuilt from the rows, so the hole is downloaded again.
func realDBRepairReopens(t *testing.T, storage *ormStorage.Storage) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	q, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	defer conn.Release()
	catalog := ormCatalog.NewCatalog()
	sid := int32(1_200_000_000 + rand.New(rand.NewSource(time.Now().UnixNano())).Intn(800_000_000))
	ins := &orm.Instrument{ID: sid, Scope: "agg", Kind: orm.KindSpot, Symbol: "REP" + ormtest.RealDBRunID() + "/USDT",
		Base: "REP", Quote: "USDT"}
	catalog.Cache(ins)
	const minute, base = int64(60_000), int64(1_699_999_200_000)
	options := ormStorage.NewKlineRuntimeOptions(nil, nil, base+1000*minute, storage)
	sess := ormCatalog.On(q).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(options).
		WithExchange(&ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{ID: "agg"}})
	rows := []*banexg.Kline{}
	for _, i := range []int64{0, 1, 2, 3, 4} {
		rows = append(rows, &banexg.Kline{Time: base + i*minute, Open: 1, High: 1, Low: 1, Close: 1, Volume: 1})
	}
	if _, err := On(sess).InsertKLinesAuto(ctx, "1m", ins, rows, false); err != nil {
		t.Fatal(err)
	}
	// a stale record claims ten minutes
	if err := On(sess).UpdateSRanges(ctx, sid, ins.BarTable("1m"), "1m", base, base+10*minute, true); err != nil {
		t.Fatal(err)
	}
	covered := func() []orm.MSRange {
		got, err := On(sess).GetCoveredRanges(ctx, sid, ins.BarTable("1m"), "1m", base, base+10*minute)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	ormtest.RealDBEventually(t, "stale coverage", func() bool {
		return reflect.DeepEqual(covered(), []orm.MSRange{{Start: base, Stop: base + 10*minute}})
	})
	if err := On(sess).RepairKlineRangeFromPhysical(ctx, sid, "1m", base, base+10*minute); err != nil {
		t.Fatal(err)
	}
	want := []orm.MSRange{{Start: base, Stop: base + 5*minute}}
	ormtest.RealDBEventually(t, "repaired coverage", func() bool { return reflect.DeepEqual(covered(), want) })
}

func TestRealDBTimescaleCoverageHoles(t *testing.T) {
	testutil.RequireIntegration(t)
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescaledb")
	realDBRecoveryReopensHole(t, storage)
	realDBAggHole(t, storage)
	realDBSparseQuietBucket(t, storage)
}

func TestRealDBQuestCoverageHoles(t *testing.T) {
	testutil.RequireIntegration(t)
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	realDBRecoveryReopensHole(t, storage)
	realDBAggHole(t, storage)
	realDBSparseQuietBucket(t, storage)
}

func holeFixture(t *testing.T, storage *ormStorage.Storage) (context.Context, *ormStorage.Queries, *orm.Instrument, int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	q, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	t.Cleanup(conn.Release)
	catalog := ormCatalog.NewCatalog()
	sid := int32(1_200_000_000 + rand.New(rand.NewSource(time.Now().UnixNano())).Intn(800_000_000))
	ins := &orm.Instrument{ID: sid, Scope: "agg", Kind: orm.KindSpot, Symbol: "HOLE" + ormtest.RealDBRunID() + "/USDT",
		Base: "HOLE", Quote: "USDT"}
	catalog.Cache(ins)
	const base = int64(1_699_999_200_000)
	options := ormStorage.NewKlineRuntimeOptions(nil, nil, base+10_000*60_000, storage)
	sess := ormCatalog.On(q).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(options).
		WithExchange(&ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{ID: "agg"}})
	return ctx, sess, ins, base
}

func flatBars(base int64, minutes ...int64) []*banexg.Kline {
	out := make([]*banexg.Kline, 0, len(minutes))
	for _, i := range minutes {
		out = append(out, &banexg.Kline{Time: base + i*60_000, Open: 1, High: 1, Low: 1, Close: 1, Volume: 1})
	}
	return out
}

func coveredEventually(t *testing.T, ctx context.Context, sess *ormStorage.Queries, ins *orm.Instrument, tf string,
	start, stop int64, want []orm.MSRange) {
	t.Helper()
	var got []orm.MSRange
	defer func() {
		if t.Failed() {
			t.Logf("%s coverage = %v, want %v", tf, got, want)
		}
	}()
	ormtest.RealDBEventually(t, tf+" coverage", func() bool {
		var err error
		got, err = On(sess).GetCoveredRanges(ctx, ins.ID, ins.BarTable(tf), tf, start, stop)
		return err == nil && reflect.DeepEqual(got, want)
	})
}

// A job that died after recording its whole span, before recording the hole in it, is recovered with the hole.
func realDBRecoveryReopensHole(t *testing.T, storage *ormStorage.Storage) {
	ctx, sess, ins, base := holeFixture(t, storage)
	const minute = int64(60_000)
	if _, err := On(sess).InsertKLinesAuto(ctx, "1m", ins, flatBars(base, 0, 1, 2, 3, 4, 200, 201, 202, 203, 204), false); err != nil {
		t.Fatal(err)
	}
	table := ins.BarTable("1m")
	if err := On(sess).UpdateSRanges(ctx, ins.ID, table, "1m", base, base+205*minute, true); err != nil {
		t.Fatal(err)
	}
	coveredEventually(t, ctx, sess, ins, "1m", base, base+205*minute, []orm.MSRange{{Start: base, Stop: base + 205*minute}})
	ts, err := On(sess).AddInsKline(ctx, AddInsKlineParams{Sid: ins.ID, Timeframe: "1m", StartMs: base, StopMs: base + 205*minute})
	if err != nil || ts.IsZero() {
		t.Fatalf("add marker: %v %v", ts, err)
	}
	if err := On(sess).ReleaseInsertOwnership(ins.ID, "1m", ts); err != nil {
		t.Fatal(err)
	}
	ormtest.RealDBEventually(t, "recovery", func() bool {
		out, err := On(sess).RecoverOrphanIns(ctx, ins.ID, "1m", ins)
		if err != nil {
			t.Fatal(err)
		}
		return out == OrphanRecovered
	})
	coveredEventually(t, ctx, sess, ins, "1m", base, base+205*minute,
		[]orm.MSRange{{Start: base, Stop: base + 5*minute}, {Start: base + 200*minute, Stop: base + 205*minute}})
}

// A larger bucket without any source bar is a hole of the larger timeframe on both backends.
func realDBAggHole(t *testing.T, storage *ormStorage.Storage) {
	ctx, sess, ins, base := holeFixture(t, storage)
	const minute = int64(60_000)
	if err := On(sess).UpdateSRanges(ctx, ins.ID, ins.BarTable("1m"), "1m", base, base+15*minute, true); err != nil {
		t.Fatal(err)
	}
	coveredEventually(t, ctx, sess, ins, "1m", base, base+15*minute, []orm.MSRange{{Start: base, Stop: base + 15*minute}})
	if _, err := On(sess).InsertKLinesAuto(ctx, "1m", ins, flatBars(base, 0, 1, 2, 3, 4, 10, 11, 12, 13, 14), true); err != nil {
		t.Fatal(err)
	}
	coveredEventually(t, ctx, sess, ins, "5m", base, base+15*minute,
		[]orm.MSRange{{Start: base, Stop: base + 5*minute}, {Start: base + 10*minute, Stop: base + 15*minute}})
}

// A fully known bucket holding a single bar without a trade is a flat bar on both backends.
func realDBSparseQuietBucket(t *testing.T, storage *ormStorage.Storage) {
	ctx, sess, ins, base := holeFixture(t, storage)
	const minute = int64(60_000)
	if err := On(sess).UpdateSRanges(ctx, ins.ID, ins.BarTable("1m"), "1m", base, base+5*minute, true); err != nil {
		t.Fatal(err)
	}
	coveredEventually(t, ctx, sess, ins, "1m", base, base+5*minute, []orm.MSRange{{Start: base, Stop: base + 5*minute}})
	bars := flatBars(base, 4)
	bars[0].Volume = 0
	if _, err := On(sess).InsertKLinesAuto(ctx, "1m", ins, bars, true); err != nil {
		t.Fatal(err)
	}
	coveredEventually(t, ctx, sess, ins, "5m", base, base+5*minute, []orm.MSRange{{Start: base, Stop: base + 5*minute}})
	ormtest.RealDBEventually(t, "the flat 5m bar", func() bool {
		times, err := On(sess).GetKLineTimes(ctx, ins.ID, "5m", base, base+5*minute)
		return err == nil && reflect.DeepEqual(times, []int64{base})
	})
}
