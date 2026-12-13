package series

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestQuestMetadataReleaseVersionFollowsOwnerVersion(t *testing.T) {
	owner := qdbx.NormalizeTimestamp(time.Now().Add(time.Hour))
	var released time.Time
	db := &ormtest.VisibilityDBStub{ExecX: func(_ string, args ...any) (pgconn.CommandTag, error) {
		released = args[2].(time.Time)
		return pgconn.CommandTag{}, nil
	}}
	if err := On(storagetest.TestQueries(t, db, true)).DelInsKline(context.Background(), 823412, "1m", owner); err != nil {
		t.Fatal(err)
	}
	if !released.After(owner) {
		t.Fatalf("release reuses/regresses owner version: %s <= %s", released, owner)
	}
}

func TestQuestMetadataMutableRangeFilterDoesNotResurrectOldSpan(t *testing.T) {
	db := &ormtest.VisibilityDBStub{QueryX: func(sql string, _ ...any) (pgx.Rows, error) {
		latest := strings.Index(sql, "LATEST BY sid, tbl, timeframe, start_ms")
		filter := strings.Index(sql, "stop_ms > $4")
		if latest < 0 || filter < latest || !strings.Contains(sql[latest:filter], ")") {
			// The old span overlaps the requested window, but its latest
			// replacement ends before it. Filtering stop_ms first resurrects it.
			return ormtest.NewInterfaceRows([][]any{{int64(1), int64(100), true, time.Now().UTC()}}), nil
		}
		return ormtest.NewInterfaceRows(nil), nil
	}}
	got, err := On(storagetest.TestQueries(t, db, true)).loadSRangesSpansFromDB(context.Background(), 1, "x", "1m", 50, 100)
	if err != nil || len(got) != 0 {
		t.Fatalf("outdated mutable range resurrected: %+v, %v", got, err)
	}
}
