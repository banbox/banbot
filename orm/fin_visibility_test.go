package orm

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// finQuestStub is a QuestDB double for the fundamentals write path: the WAL is reported applied, reads of the
// table return nothing (the write is not applied yet) and the visibility probe sees the written row only after
// visibleAfter probes (never when negative).
type finQuestStub struct {
	inserts      []string
	insertRows   int
	otherExecs   []string
	probes       int
	visibleAfter int
	srangeWrites int
}

func (s *finQuestStub) Exec(_ context.Context, sql string, args ...interface{}) (pgconn.CommandTag, error) {
	switch {
	case strings.HasPrefix(sql, "INSERT INTO fin_"):
		s.inserts = append(s.inserts, sql)
		s.insertRows += strings.Count(sql, "),(") + 1
	case strings.Contains(sql, "sranges"):
		s.srangeWrites++
	default:
		s.otherExecs = append(s.otherExecs, sql)
	}
	return pgconn.CommandTag{}, nil
}

func (s *finQuestStub) Query(_ context.Context, sql string, _ ...interface{}) (pgx.Rows, error) {
	return newFakeRows(nil), nil
}

func (s *finQuestStub) QueryRow(_ context.Context, sql string, _ ...interface{}) pgx.Row {
	switch {
	case strings.Contains(sql, "wal_tables()"):
		return fakeRow{vals: []any{int64(7), int64(7), false}}
	case strings.HasPrefix(sql, "SELECT count() FROM fin_"):
		s.probes++
		if s.visibleAfter >= 0 && s.probes > s.visibleAfter {
			return fakeRow{vals: []any{int64(1)}}
		}
		return fakeRow{vals: []any{int64(0)}}
	}
	return fakeRow{err: pgx.ErrNoRows}
}

func (s *finQuestStub) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, nil
}

func finStubQueries(t *testing.T, stub *finQuestStub) *Queries {
	t.Helper()
	oldQuest, oldWait := IsQuestDB, questWaitForCondition
	IsQuestDB = true
	// poll without sleeping: three probes, then the timeout
	questWaitForCondition = func(_ context.Context, _ time.Duration, _ time.Duration, check func() (bool, error)) (bool, error) {
		for i := 0; i < 3; i++ {
			if ok, err := check(); err != nil || ok {
				return ok, err
			}
		}
		return false, nil
	}
	t.Cleanup(func() { IsQuestDB, questWaitForCondition = oldQuest, oldWait })
	return New(stub)
}

func finStubRows() []*FinRow {
	return []*FinRow{
		{PubMS: 2000, PeriodEnd: 1000, Period: FinPeriodQuarter, Currency: "CNY", Items: map[string]float64{banexg.FinRevenue: 1, "src_field": 2}},
		{PubMS: 3000, PeriodEnd: 1500, Period: FinPeriodQuarter, Currency: "CNY", Items: map[string]float64{banexg.FinRevenue: 3}},
	}
}

// A QuestDB INSERT is not readable at once: the save polls for its last row instead of trusting one read.
func TestSaveFinReportsQuestPollsUntilTheWrittenRowIsVisible(t *testing.T) {
	stub := &finQuestStub{visibleAfter: 2}
	q := finStubQueries(t, stub)
	res, err := q.SaveFinReports(context.Background(), FinIncome, 41, finStubRows(), 9000)
	if err != nil || res.Written != 2 || res.LastPubMS != 3000 {
		t.Fatalf("save: %+v err=%v", res, err)
	}
	if stub.probes != 3 || len(stub.inserts) != 1 || stub.insertRows != 2 {
		t.Fatalf("probes=%d inserts=%d rows=%d", stub.probes, len(stub.inserts), stub.insertRows)
	}
	if !strings.Contains(stub.inserts[0], "(sid,ts,end_ms,period_end,period,currency,") || strings.Contains(stub.inserts[0], "ON CONFLICT") {
		t.Fatalf("questdb insert = %s", stub.inserts[0])
	}
}

// When the written rows do not become readable in time the save reports an error and leaves them in place: no
// delete, no rewrite, no second insert. The empty reads in between prove nothing about the write.
func TestSaveFinReportsQuestVisibilityTimeoutKeepsWrittenRows(t *testing.T) {
	stub := &finQuestStub{visibleAfter: -1}
	q := finStubQueries(t, stub)
	res, err := q.SaveFinReports(context.Background(), FinIncome, 41, finStubRows(), 9000)
	if err == nil || err.Code != core.ErrDbReadFail || !strings.Contains(err.Short(), "not visible before timeout") {
		t.Fatalf("a visibility timeout must be an error, got %v", err)
	}
	if res == nil || res.Written != 2 {
		t.Fatalf("the result must still report the rows that were written: %+v", res)
	}
	if len(stub.inserts) != 1 || len(stub.otherExecs) != 0 {
		t.Fatalf("after a timeout nothing may be undone or rewritten: inserts=%d other=%v", len(stub.inserts), stub.otherExecs)
	}
}

type finStubVenue struct {
	banexg.BanExchange
	calls int
}

func (v *finStubVenue) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: "stubsrc"} }

func (v *finStubVenue) FetchFinReports(symbol, statement, period string, since int64, limit int, params map[string]interface{}) ([]*banexg.FinReport, *errs.Error) {
	v.calls++
	return []*banexg.FinReport{{Symbol: symbol, Statement: statement, Period: period, EndTime: 1000, PubTime: 2000, Currency: "CNY",
		Items: map[string]float64{banexg.FinRevenue: 1}}}, nil
}

// A sync whose rows are not confirmed readable must not move the fetched-through watermark: the next sync has
// to repeat the request instead of believing the range is stored.
func TestSyncFinReportsQuestVisibilityTimeoutKeepsWatermark(t *testing.T) {
	stub := &finQuestStub{visibleAfter: -1}
	q := finStubQueries(t, stub)
	venue := &finStubVenue{}
	ins := &Instrument{ID: 43, Symbol: "STUB.SH"}
	opts := FinSyncOptions{NowMS: 50_000, Statements: []string{FinIncome}}
	forget := func() { // the coverage cache is per process: do not leak this run's watermark into another
		for _, period := range FinPeriods(FinIncome) {
			table, tf, _ := finCoverageKey(FinIncome, period, "stubsrc")
			q.deleteCachedSRanges(ins.ID, table, tf)
		}
	}
	forget()
	t.Cleanup(forget)
	res, err := SyncFinReports(context.Background(), q, venue, ins, opts)
	if err == nil || res == nil || res.Written != 1 {
		t.Fatalf("sync must fail on the visibility timeout: %+v err=%v", res, err)
	}
	if stub.srangeWrites != 0 {
		t.Fatalf("the watermark moved although the rows were not confirmed: %d sranges writes", stub.srangeWrites)
	}
	if venue.calls != 1 {
		t.Fatalf("the sync must stop at the first unconfirmed statement, made %d requests", venue.calls)
	}
	// once the rows are readable the same sync completes and records the watermark
	stub.visibleAfter = 0
	if res, err = SyncFinReports(context.Background(), q, venue, ins, opts); err != nil {
		t.Fatalf("retry: %+v err=%v", res, err)
	}
	if stub.srangeWrites == 0 {
		t.Fatal("a confirmed sync must record its watermark")
	}
}
