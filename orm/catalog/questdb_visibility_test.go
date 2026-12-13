package catalog

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestWaitForQuestExsymbolVisiblePollsUntilRowVisible(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(3)

	calls := 0
	db := &ormtest.VisibilityDBStub{
		QueryRowX: func(sql string, args ...interface{}) pgx.Row {
			calls++
			if calls < 3 {
				return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
					return pgx.ErrNoRows
				}}
			}
			return ormtest.InstrumentFakeRow(&orm.Instrument{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT"})
		},
	}

	item, err := waitForQuestInstrumentVisible(context.Background(), storagetest.TestQueries(t, db, true, poll), 7)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if item == nil || item.ID != 7 || item.Symbol != "BTC/USDT" {
		t.Fatalf("unexpected item: %+v", item)
	}
	if calls < 3 {
		t.Fatalf("expected polling, calls=%d", calls)
	}
}

func TestQuestExsymbolVisibilityPropagatesHardQueryFailure(t *testing.T) {
	checks := []struct {
		name string
		call func(*storage.Queries) error
	}{
		{name: "batch", call: func(q *storage.Queries) error {
			_, err := questInstrumentsVisible(context.Background(), q, []ExSymbolRecoveryRow{{
				Instrument: orm.Instrument{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT"},
			}})
			return err
		}},
		{name: "single", call: func(q *storage.Queries) error {
			_, err := waitForQuestInstrumentVisible(context.Background(), q, 7)
			return err
		}},
	}
	failures := []struct {
		name string
		err  error
	}{
		{name: "connection", err: errors.New("connection lost")},
		{name: "syntax", err: &pgconn.PgError{Code: "42601", Message: "syntax error"}},
		{name: "permission", err: &pgconn.PgError{Code: "42501", Message: "permission denied"}},
	}
	for _, check := range checks {
		for _, failure := range failures {
			t.Run(check.name+"/"+failure.name, func(t *testing.T) {
				calls := 0
				db := &ormtest.VisibilityDBStub{QueryRowX: func(string, ...interface{}) pgx.Row {
					calls++
					return ormtest.VisibilityRowStub{ScanX: func(...interface{}) error { return failure.err }}
				}}
				if err := check.call(storagetest.TestQueries(t, db, true)); !errors.Is(err, failure.err) {
					t.Fatalf("visibility error = %v, want hard error", err)
				}
				if calls != 1 {
					t.Fatalf("hard query failure was retried %d times", calls)
				}
			})
		}
	}
}

func TestQuestExsymbolsVisibleWaitsForExpectedRow(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(3)

	expected := ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT"}}
	calls := 0
	db := &ormtest.VisibilityDBStub{QueryRowX: func(string, ...interface{}) pgx.Row {
		calls++
		row := expected
		if calls < 3 {
			row.Symbol = "ETH/USDT"
		}
		return ExSymbolRecoveryDBRow(row, nil)
	}}

	visible, err := questInstrumentsVisible(context.Background(), storagetest.TestQueries(t, db, true, poll), []ExSymbolRecoveryRow{expected})
	if err != nil || !visible {
		t.Fatalf("visibility = (%v, %v), want confirmed expected row", visible, err)
	}
	if calls != 3 {
		t.Fatalf("mismatched row should remain unconfirmed, calls=%d", calls)
	}
}

func TestWaitForQuestExsymbolTimestampVisibleNormalizesToMicroseconds(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(1)

	want := time.Date(2026, time.May, 27, 0, 56, 2, 336_789_123, time.UTC)
	db := &ormtest.VisibilityDBStub{
		QueryRowX: func(sql string, args ...interface{}) pgx.Row {
			return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
				maxTS := qdbx.NormalizeTimestamp(want)
				*dest[0].(**time.Time) = &maxTS
				return nil
			}}
		},
	}

	if err := waitForQuestInstrumentTimestampVisible(context.Background(), storagetest.TestQueries(t, db, true, poll), 1337, want); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}
