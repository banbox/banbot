package ormtest

import (
	"context"
	"strings"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// finQuestStub is a QuestDB double for the fundamentals write path: the WAL is reported applied, reads of the
// table return nothing (the write is not applied yet) and the visibility probe sees the written row only after
// visibleAfter probes (never when negative).
type FinQuestStub struct {
	Inserts      []string
	InsertRows   int
	OtherExecs   []string
	Probes       int
	VisibleAfter int
	SrangeWrites int
}

func (s *FinQuestStub) Exec(_ context.Context, sql string, args ...interface{}) (pgconn.CommandTag, error) {
	switch {
	case strings.HasPrefix(sql, "INSERT INTO fin_"):
		s.Inserts = append(s.Inserts, sql)
		s.InsertRows += strings.Count(sql, "),(") + 1
	case strings.Contains(sql, "sranges"):
		s.SrangeWrites++
	default:
		s.OtherExecs = append(s.OtherExecs, sql)
	}
	return pgconn.CommandTag{}, nil
}

func (s *FinQuestStub) Query(_ context.Context, sql string, _ ...interface{}) (pgx.Rows, error) {
	return NewFakeRows(nil), nil
}

func (s *FinQuestStub) QueryRow(_ context.Context, sql string, _ ...interface{}) pgx.Row {
	switch {
	case strings.Contains(sql, "wal_tables()"):
		return FakeRow{Vals: []any{int64(7), int64(7), false}}
	case strings.HasPrefix(sql, "SELECT count() FROM fin_"):
		s.Probes++
		if s.VisibleAfter >= 0 && s.Probes > s.VisibleAfter {
			return FakeRow{Vals: []any{int64(1)}}
		}
		return FakeRow{Vals: []any{int64(0)}}
	}
	return FakeRow{Err: pgx.ErrNoRows}
}

func (s *FinQuestStub) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, nil
}

type FinStubVenue struct {
	banexg.BanExchange
	Calls int
}

func (v *FinStubVenue) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: "stubsrc"} }

func (v *FinStubVenue) FetchFinReports(symbol, statement, period string, since int64, limit int, params map[string]interface{}) ([]*banexg.FinReport, *errs.Error) {
	v.Calls++
	return []*banexg.FinReport{{Symbol: symbol, Statement: statement, Period: period, EndTime: 1000, PubTime: 2000, Currency: "CNY",
		Items: map[string]float64{banexg.FinRevenue: 1}}}, nil
}
