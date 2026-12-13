package fin

import (
	"context"
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
)

func finStubRows() []*FinRow {
	return []*FinRow{
		{PubMS: 2000, PeriodEnd: 1000, Period: FinPeriodQuarter, Currency: "CNY", Items: map[string]float64{banexg.FinRevenue: 1, "src_field": 2}},
		{PubMS: 3000, PeriodEnd: 1500, Period: FinPeriodQuarter, Currency: "CNY", Items: map[string]float64{banexg.FinRevenue: 3}},
	}
}

// A QuestDB INSERT is not readable at once: the save polls for its last row instead of trusting one read.
func TestSaveFinReportsQuestPollsUntilTheWrittenRowIsVisible(t *testing.T) {
	stub := &ormtest.FinQuestStub{VisibleAfter: 2}
	q := storagetest.FinStubQueries(t, stub)
	res, err := On(q).SaveFinReports(context.Background(), FinIncome, 41, finStubRows(), 9000)
	if err != nil || res.Written != 2 || res.LastPubMS != 3000 {
		t.Fatalf("save: %+v err=%v", res, err)
	}
	if stub.Probes != 3 || len(stub.Inserts) != 1 || stub.InsertRows != 2 {
		t.Fatalf("probes=%d inserts=%d rows=%d", stub.Probes, len(stub.Inserts), stub.InsertRows)
	}
	if !strings.Contains(stub.Inserts[0], "(sid,ts,end_ms,period_end,period,currency,") || strings.Contains(stub.Inserts[0], "ON CONFLICT") {
		t.Fatalf("questdb insert = %s", stub.Inserts[0])
	}
}

// When the written rows do not become readable in time the save reports an error and leaves them in place: no
// delete, no rewrite, no second insert. The empty reads in between prove nothing about the write.
func TestSaveFinReportsQuestVisibilityTimeoutKeepsWrittenRows(t *testing.T) {
	stub := &ormtest.FinQuestStub{VisibleAfter: -1}
	q := storagetest.FinStubQueries(t, stub)
	res, err := On(q).SaveFinReports(context.Background(), FinIncome, 41, finStubRows(), 9000)
	if err == nil || err.Code != core.ErrDbReadFail || !strings.Contains(err.Short(), "not visible before timeout") {
		t.Fatalf("a visibility timeout must be an error, got %v", err)
	}
	if res == nil || res.Written != 2 {
		t.Fatalf("the result must still report the rows that were written: %+v", res)
	}
	if len(stub.Inserts) != 1 || len(stub.OtherExecs) != 0 {
		t.Fatalf("after a timeout nothing may be undone or rewritten: inserts=%d other=%v", len(stub.Inserts), stub.OtherExecs)
	}
}

// A sync whose rows are not confirmed readable must not move the fetched-through watermark: the next sync has
// to repeat the request instead of believing the range is stored.
func TestSyncFinReportsQuestVisibilityTimeoutKeepsWatermark(t *testing.T) {
	stub := &ormtest.FinQuestStub{VisibleAfter: -1}
	q := storagetest.FinStubQueries(t, stub)
	venue := &ormtest.FinStubVenue{}
	ins := &orm.Instrument{ID: 43, Symbol: "STUB.SH"}
	opts := FinSyncOptions{NowMS: 50_000, Statements: []string{FinIncome}}
	forget := func() { // the coverage cache is per process: do not leak this run's watermark into another
		for _, period := range FinPeriods(FinIncome) {
			table, tf, _ := finCoverageKey(FinIncome, period, "stubsrc")
			series.On(q).DeleteCachedSRanges(ins.ID, table, tf)
		}
	}
	forget()
	t.Cleanup(forget)
	res, err := SyncFinReports(context.Background(), q, venue, ins, opts)
	if err == nil || res == nil || res.Written != 1 {
		t.Fatalf("sync must fail on the visibility timeout: %+v err=%v", res, err)
	}
	if stub.SrangeWrites != 0 {
		t.Fatalf("the watermark moved although the rows were not confirmed: %d sranges writes", stub.SrangeWrites)
	}
	if venue.Calls != 1 {
		t.Fatalf("the sync must stop at the first unconfirmed statement, made %d requests", venue.Calls)
	}
	// once the rows are readable the same sync completes and records the watermark
	stub.VisibleAfter = 0
	if res, err = SyncFinReports(context.Background(), q, venue, ins, opts); err != nil {
		t.Fatalf("retry: %+v err=%v", res, err)
	}
	if stub.SrangeWrites == 0 {
		t.Fatal("a confirmed sync must record its watermark")
	}
}
