package calendarstore

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
)

func TestWaitForQuestCalendarVersionVisibleNormalizesToMicroseconds(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(1)

	want := time.Date(2026, time.May, 27, 17, 4, 23, 129_654_321, time.UTC)
	db := &ormtest.VisibilityDBStub{
		QueryRowX: func(sql string, args ...interface{}) pgx.Row {
			return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
				maxTS := qdbx.NormalizeTimestamp(want)
				*dest[0].(**time.Time) = &maxTS
				return nil
			}}
		},
	}

	if err := awaitCalendarVersion(t, storagetest.TestQueries(t, db, true, poll), want); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestWaitForQuestCalendarVersionVisibleTimeoutIsRetryable(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(2)
	db := &ormtest.VisibilityDBStub{
		QueryRowX: func(string, ...interface{}) pgx.Row {
			return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
				*dest[0].(**time.Time) = nil
				return nil
			}}
		},
	}

	err := awaitCalendarVersion(t, storagetest.TestQueries(t, db, true, poll), time.Unix(0, 0))
	var typedErr *errs.Error
	if !errors.As(err, &typedErr) || typedErr.Code != core.ErrDbReadFail ||
		!strings.Contains(typedErr.Short(), "calendar_day_q calendar_id=XSHG") {
		t.Fatalf("calendar visibility timeout = %v, want retryable timeout with table identity", err)
	}
}

func awaitCalendarVersion(t *testing.T, q *storage.Queries, want time.Time) error {
	t.Helper()
	return q.Backend().AwaitVersion(context.Background(), q, CalendarDaySpec, "calendar_id", "XSHG", want)
}
