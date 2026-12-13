package series

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestAddInsKlinePgConflictDoesNotTakeClaim(t *testing.T) {
	db := &ormtest.InsKlineExecStub{Tag: pgconn.NewCommandTag("INSERT 0 0")}
	q := storagetest.TestQueries(t, db, false)
	key := On(q).insertLockKey(7, "15m")
	On(q).insLocks().release(key)

	claimed, err := On(q).tryAddInsKlinePg(context.Background(), AddInsKlineParams{Sid: 7, Timeframe: "15m", StartMs: 10, StopMs: 20})
	if err != nil {
		t.Fatal(err)
	}
	if claimed {
		t.Fatal("conflicting insert must not take claim")
	}
	if len(db.ExecSQL) != 1 || !strings.Contains(db.ExecSQL[0], "ON CONFLICT (sid, timeframe) DO NOTHING") {
		t.Fatalf("unexpected claim SQL: %v", db.ExecSQL)
	}
	_, locked := On(q).insLocks().get(key)
	if locked {
		t.Fatal("losing database claim must release the in-process guard")
	}
}

func TestAddInsKlineQuestFileConflictSkipsDatabase(t *testing.T) {
	db := &ormtest.RepairDBStub{}
	q := storagetest.TestQueries(t, db, true)
	key := On(q).insertLockKey(8, "15m")
	On(q).insLocks().release(key)

	ownerTS := qdbx.NormalizeTimestamp(time.Now().Add(-time.Second))
	root := q.InsertLockRoot()
	claimed, err := q.AcquireInsertFileLock(root, 8, "15m", ownerTS)
	if err != nil || !claimed {
		t.Fatalf("owner claim failed: claimed=%v err=%v", claimed, err)
	}
	defer q.ReleaseInsertFileLock(root, 8, "15m", ownerTS)

	ts, err := On(q).AddInsKline(context.Background(), AddInsKlineParams{Sid: 8, Timeframe: "15m", StartMs: 10, StopMs: 20})
	if err != nil {
		t.Fatal(err)
	}
	if !ts.IsZero() {
		t.Fatalf("conflicting file claim must lose: %s", ts)
	}
	if len(db.ExecSQL) != 0 {
		t.Fatalf("loser must not write a recovery marker: %v", db.ExecSQL)
	}
}

func TestDelInsKlineFailureReleasesLeaseButKeepsMarker(t *testing.T) {
	db := &ormtest.RepairDBStub{ExecErr: errors.New("delete marker failed")}
	q := storagetest.TestQueries(t, db, true)
	ts := qdbx.NormalizeTimestamp(time.Now())
	root := q.InsertLockRoot()
	claimed, err := q.AcquireInsertFileLock(root, 9, "15m", ts)
	if err != nil || !claimed {
		t.Fatalf("claim failed: claimed=%v err=%v", claimed, err)
	}
	if err := On(q).DelInsKline(context.Background(), 9, "15m", ts); err == nil {
		t.Fatal("expected marker deletion error")
	}
	active, err := storage.KlineInsertFileLockActive(root, 9, "15m")
	if err != nil {
		t.Fatal(err)
	}
	if active {
		t.Fatal("failed owner must release its lease so recovery can proceed")
	}
}
