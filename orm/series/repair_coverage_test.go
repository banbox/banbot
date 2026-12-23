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
