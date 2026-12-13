package download

import (
	"context"
	"math/rand"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/adjust/adjusttest"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
)

func TestRealDBQuestAdjustments(t *testing.T) {
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	realDBAdjustments(t, storage)
}

func TestRealDBTimescaleAdjustments(t *testing.T) {
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescale")
	realDBAdjustments(t, storage)
}

func realDBAdjustments(t *testing.T, storage *ormStorage.Storage) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	base, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	defer conn.Release()
	quest := storage.IsQuestDB()

	// schema: the share column and the corporate action table of this backend
	factorTable, actionTable := adjust.AdjFactorTablePg, ormStorage.CorpActionTablePg
	if quest {
		factorTable, actionTable = adjust.AdjFactorTableQ, ormStorage.CorpActionTableQ
	}
	if cols := storagetest.RealDBTableColumns(t, ctx, base, factorTable); !cols["share"] || !cols["factor"] || !cols["sub_id"] {
		t.Fatalf("%s columns = %v", factorTable, cols)
	}
	cols := storagetest.RealDBTableColumns(t, ctx, base, actionTable)
	for _, name := range []string{"sid", "ex_ms", "type", "ratio", "cash", "currency", "pay_ms", "is_deleted"} {
		if !cols[name] {
			t.Fatalf("%s lacks column %s: %v", actionTable, name, cols)
		}
	}

	sid := int32(1_200_000_000 + rand.New(rand.NewSource(time.Now().UnixNano())).Intn(800_000_000))
	run := ormtest.RealDBRunID()
	const tz = "Asia/Shanghai"
	ms := func(text string) int64 { return ormtest.TestCalMS(t, tz, text) }
	nowMS := ms("2024-04-20 00:00")
	newRuntime := func() (*ormCatalog.Catalog, *ormStorage.Queries) {
		catalog := ormCatalog.NewCatalog()
		options := ormStorage.NewKlineRuntimeOptions(nil, nil, nowMS, storage)
		options.Live = true
		return catalog, ormCatalog.On(base).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(options).
			WithExchange(&ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{ID: "p52", Min1mHole: 0}})
	}
	catalog, q := newRuntime()
	ins := catalogtest.TestBindCalendar(catalog, &orm.Instrument{ID: sid, Scope: "XP52", Asset: banexg.AssetStock, Kind: orm.KindSpot,
		Symbol: "P52" + run + ".SH", Base: "P52", Quote: "CNY"}, "XP52"+run, ormtest.TestAShareCalendar(t, 20240101, 20241231, 20240404, 20240405))

	// 1. corporate actions: idempotent upsert, range read, tombstones
	exSplit, exDiv, exLate := ms("2024-04-10 00:00"), ms("2024-04-12 00:00"), ms("2024-06-03 00:00")
	actions := []*orm.CorpAction{
		{Sid: sid, ExMS: exSplit, Type: orm.CorpSplit, Ratio: 2},
		{Sid: sid, ExMS: exDiv, Type: orm.CorpDividend, Cash: 0.5, Currency: "CNY", PayMS: exDiv + 86400000},
		{Sid: sid, ExMS: exLate, Type: orm.CorpRights, Ratio: 0.3, Cash: 8},
	}
	if n, err := adjust.On(q).SaveCorpActions(ctx, actions); err != nil || n != 3 {
		t.Fatalf("save: n=%d err=%v", n, err)
	}
	got := adjusttest.ListActions(t, q, sid, 0, 0)
	if len(got) != 3 || got[0] != *actions[0] || got[1] != *actions[1] || got[2] != *actions[2] {
		t.Fatalf("read back %+v", got)
	}
	if n, err := adjust.On(q).SaveCorpActions(ctx, actions); err != nil || n != 0 {
		t.Fatalf("an identical save wrote %d rows, err=%v", n, err)
	}
	changed := *actions[1]
	changed.Cash = 0.6
	if n, err := adjust.On(q).SaveCorpActions(ctx, []*orm.CorpAction{&changed}); err != nil || n != 1 {
		t.Fatalf("correction: n=%d err=%v", n, err)
	}
	if got = adjusttest.ListActions(t, q, sid, exDiv, exLate); len(got) != 1 || got[0].Cash != 0.6 {
		t.Fatalf("range read after a correction = %+v", got)
	}
	if n, err := adjust.On(q).DelCorpActions(ctx, sid, actions[2].Key()); err != nil || n != 1 {
		t.Fatalf("delete: n=%d err=%v", n, err)
	}
	if got = adjusttest.ListActions(t, q, sid, 0, 0); len(got) != 2 {
		t.Fatalf("after a delete: %+v", got)
	}
	if n, err := adjust.On(q).DelCorpActions(ctx, sid, actions[2].Key()); err != nil || n != 0 {
		t.Fatalf("second delete: n=%d err=%v", n, err)
	}
	if n, err := adjust.On(q).SaveCorpActions(ctx, actions[2:]); err != nil || n != 1 {
		t.Fatalf("re-adding a deleted action: n=%d err=%v", n, err)
	}
	if n, err := adjust.On(q).SaveCorpActions(ctx, []*orm.CorpAction{actions[1]}); err != nil || n != 1 {
		t.Fatalf("restore the dividend: n=%d err=%v", n, err)
	}

	// 2. derive the factor line from the stored actions and stored raw daily bars
	days := []string{"2024-04-08", "2024-04-09", "2024-04-10", "2024-04-11", "2024-04-12", "2024-04-15"}
	closes := []float64{19.5, 20, 10.1, 10, 9.6, 9.7}
	var rows []*orm.DataSeries
	for i, day := range days {
		ts := ms(day + " 00:00")
		rows = append(rows, &orm.DataSeries{Source: orm.SeriesSourceKline, Sid: sid, TimeMS: ts, EndMS: ins.Calendar().Bind(86400000).BarEnd(ts),
			TimeFrame: "1d", Closed: true, Ins: ins, Values: map[string]any{
				"open": closes[i], "high": closes[i] + 0.2, "low": closes[i] - 0.2, "close": closes[i], "volume": 1000.0}})
	}
	if n, err := series.On(q).Insert(context.Background(), series.InsertRequest{TimeFrame: "1d", Ins: ins, Rows: rows, AggBig: true}); err != nil || n != int64(len(rows)) {
		t.Fatalf("insert 1d bars: n=%d err=%v", n, err)
	}
	venue := &ormtest.AdjActionVenue{AdjVenueCalls: &ormtest.AdjVenueCalls{}}
	for _, a := range actions {
		venue.Actions = append(venue.Actions, &banexg.CorpAction{Type: a.Type, ExTime: a.ExMS, Ratio: a.Ratio, Cash: a.Cash,
			Currency: a.Currency, PayTime: a.PayMS})
	}
	want := []orm.AdjPoint{
		{StartMS: exSplit, Factor: 2, Share: 2},
		{StartMS: exDiv, Factor: 2 * 10 / 9.5, Share: 2},
	}
	res, err := SyncAdjustments(ctx, q, venue, ins, nowMS)
	if err != nil {
		t.Fatal(err)
	}
	if res.Actions.Written != 0 || res.Factors.Source != AdjSourceActions || !ormtest.AdjPointsNear(res.Factors.Added, want) ||
		len(res.Factors.Pending)+len(res.Factors.Conflicts) != 0 {
		t.Fatalf("sync = %+v / %+v", res.Actions, res.Factors)
	}
	if got := adjusttest.StoredPoints(t, q, sid); !ormtest.AdjPointsNear(got, want) {
		t.Fatalf("stored line = %+v", got)
	}
	if res, err = SyncAdjustments(ctx, q, venue, ins, nowMS); err != nil || len(res.Factors.Added) != 0 {
		t.Fatalf("second sync = %+v err=%v", res, err)
	}

	// 3. the line as runtimes see it: the writer at once, a runtime that never saw the write from the database
	line := adjusttest.FactorLine(t, q, sid)
	if line == nil || !ormtest.AdjPointsNear(line.Points, want) || line.Continuous() {
		t.Fatalf("writer's line = %+v", line)
	}
	_, otherQ := newRuntime()
	if other := adjusttest.FactorLine(t, otherQ, sid); other == nil || !ormtest.AdjPointsNear(other.Points, want) {
		t.Fatalf("a fresh runtime's line = %+v", other)
	}
	if none := adjusttest.FactorLine(t, otherQ, sid+1); none != nil && len(none.Points) != 0 {
		t.Fatalf("an instrument without factors has a line: %+v", none)
	}

	// 4. stored bars are raw; the segments returned with them adjust them
	adjs, read, err := series.On(q).GetSeriesFields(context.Background(), ins, "1d", nil, ms(days[0]+" 00:00"), nowMS, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(read) != len(closes) || len(adjs) != 2 {
		t.Fatalf("read %d bars with %d segments", len(read), len(adjs))
	}
	for i, row := range read {
		if c, _ := row.Values["close"].(float64); c != closes[i] {
			t.Fatalf("stored bar %d close = %v, want the raw %v", i, c, closes[i])
		}
	}
	bars, convErr := series.SeriesToKLines(read, ins)
	if convErr != nil {
		t.Fatal(convErr)
	}
	pre := ApplyAdj(adjs, bars, core.AdjFront, 0, 0)
	end := want[1].Factor
	if !ormtest.AdjNear(pre[1].Close, 20/end) || !ormtest.AdjNear(pre[1].Volume, 2000) || !ormtest.AdjNear(pre[3].Close, 10*2/end) || pre[5] != bars[5] {
		t.Fatalf("pre-adjusted closes = %v %v %v", pre[1].Close, pre[3].Close, pre[5].Close)
	}

	// 5. append-only: a different value for a stored date is reported and not written
	app, err := adjust.On(q).AppendAdjFactors(ctx, sid, []orm.AdjPoint{{StartMS: exSplit, Factor: 2.5, Share: 2}})
	if err != nil || len(app.Added) != 0 || len(app.Conflicts) != 1 {
		t.Fatalf("conflicting append = %+v err=%v", app, err)
	}
	if got := adjusttest.StoredPoints(t, q, sid); !ormtest.AdjPointsNear(got, want) {
		t.Fatalf("a conflict changed the stored line: %+v", got)
	}

	// 6. purging the instrument removes both stores, for every runtime after its next refresh
	if delErr := adjust.On(q).DelAdjFactors(ctx, sid); delErr != nil {
		t.Fatal(delErr)
	}
	if _, err = adjust.On(q).PurgeCorpActions(ctx, sid, 0, 0); err != nil {
		t.Fatal(err)
	}
	if got := adjusttest.GetFactors(t, q, sid); len(got) != 0 {
		t.Fatalf("factors after a purge: %+v", got)
	}
	if got := adjusttest.ListActions(t, q, sid, 0, 0); len(got) != 0 {
		t.Fatalf("actions after a purge: %+v", got)
	}
	if line := adjusttest.FactorLine(t, q, sid); line != nil && len(line.Points) != 0 {
		t.Fatalf("line after a purge: %+v", line)
	}
}
