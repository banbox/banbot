package adjust

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestQuestMetadataBatchVersionsSurviveClockRollback(t *testing.T) {
	var versions []time.Time
	db := &ormtest.VisibilityDBStub{ExecX: func(_ string, args ...any) (pgconn.CommandTag, error) {
		// ts, sid, sub_id, start_ms, factor, share
		for i := 0; i < len(args); i += 6 {
			versions = append(versions, args[i].(time.Time))
		}
		return pgconn.CommandTag{}, nil
	}, QueryRowX: func(sql string, _ ...any) pgx.Row {
		// the read-back of the written versions
		if !strings.HasPrefix(sql, "SELECT max(ts) FROM adj_factors_q") {
			t.Errorf("unexpected QueryRow: %s", sql)
		}
		return ormtest.VisibilityRowStub{ScanX: func(dest ...any) error {
			seen := versions[len(versions)-1]
			*dest[0].(**time.Time) = &seen
			return nil
		}}
	}}
	q := storagetest.TestQueries(t, db, true)
	factors := []orm.AdjFactor{{Sid: 1, StartMs: 1, Factor: 1}, {Sid: 1, StartMs: 2, Factor: 1}, {Sid: 1, StartMs: 3, Factor: 1}}
	future := time.Now().UTC().Add(time.Hour)
	tombstones := make([]adjFactorRow, len(factors))
	for i := range factors {
		tombstones[i] = adjFactorRow{AdjFactor: factors[i], deleted: true}
	}
	if _, err := adjFactorTable.WriteMany(context.Background(), q, tombstones, storage.AppendOpts{Floor: future}); err != nil {
		t.Fatal(err)
	}
	if _, err := adjFactorTable.WriteMany(context.Background(), q, tombstones, storage.AppendOpts{Floor: future.Add(-time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if len(versions) != 6 {
		t.Fatalf("written versions = %d, want 6", len(versions))
	}
	for i := 1; i < len(versions); i++ {
		if !versions[i].After(versions[i-1]) {
			t.Fatalf("version %d regressed: %s <= %s", i, versions[i], versions[i-1])
		}
	}
}

func TestQuestMetadataTombstoneDoesNotResurrectOldAdjFactor(t *testing.T) {
	share := float64(1)
	db := &ormtest.VisibilityDBStub{QueryX: func(sql string, _ ...any) (pgx.Rows, error) {
		// QuestDB's same-layer predicate is evaluated before latest selection.
		// A closed latest subquery must instead select the tombstone first.
		latest := strings.Index(sql, "LATEST BY sid, sub_id, start_ms")
		filter := strings.Index(sql, "coalesce(is_deleted, false)")
		if latest < 0 || filter < latest || !strings.Contains(sql[latest:filter], ")") {
			return ormtest.NewInterfaceRows([][]any{{int32(1), int32(2), int64(10), float64(3), &share}}), nil
		}
		return ormtest.NewInterfaceRows(nil), nil
	}}
	got, err := On(storagetest.TestQueries(t, db, true)).queryAdjFactors(context.Background(), 1, false, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("deleted latest factor resurrected: %+v", got)
	}
}

func TestQuestMetadataReservationFailurePreventsInsert(t *testing.T) {
	writes := 0
	db := &ormtest.VisibilityDBStub{ExecX: func(_ string, _ ...any) (pgconn.CommandTag, error) {
		writes++
		return pgconn.CommandTag{}, nil
	}}
	q := storagetest.TestQueries(t, db, true)
	if err := os.MkdirAll(filepath.Join(q.ProcessLockRoot(), "metadata_adj_factors_q.version"), 0700); err != nil {
		t.Fatal(err)
	}
	_, err := On(q).AddAdjFactors(context.Background(), []AddAdjFactorsParams{{Sid: 1, SubID: 2, StartMs: 1, Factor: 2}})
	if err == nil || writes != 0 {
		t.Fatalf("failed reservation still inserted: error=%v writes=%d", err, writes)
	}
}

func TestQuestMetadataInitialSeedTimeoutPreventsInsert(t *testing.T) {
	writes := 0
	db := &ormtest.MetadataSeedDB{
		VisibilityDBStub: ormtest.VisibilityDBStub{ExecX: func(string, ...any) (pgconn.CommandTag, error) {
			writes++
			return pgconn.CommandTag{}, nil
		}},
		Read: func(sql string, _ ...any) pgx.Row {
			if !strings.Contains(sql, "wal_tables()") {
				t.Errorf("seed read incomplete WAL snapshot: %s", sql)
			}
			return ormtest.ScriptedRow{Values: []any{int64(5), int64(4), false}}
		},
	}
	q := storagetest.TestQueries(t, db, true, storagetest.CompactWaitScript(2))
	_, err := On(q).AddAdjFactors(context.Background(), []AddAdjFactorsParams{{Sid: 1, SubID: 2, StartMs: 1, Factor: 2}})
	if err == nil || !strings.Contains(err.Error(), "visibility timeout") || writes != 0 {
		t.Fatalf("WAL timeout result: err=%v writes=%d", err, writes)
	}
	if _, err := os.Stat(filepath.Join(q.ProcessLockRoot(), "metadata_adj_factors_q.version")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("incomplete initial WAL snapshot published highwater: %v", err)
	}
	db.Read = func(sql string, _ ...any) pgx.Row {
		if strings.Contains(sql, "wal_tables()") {
			return ormtest.ScriptedRow{Values: []any{int64(5), int64(5), false}}
		}
		if strings.HasPrefix(sql, "SELECT max(ts) FROM adj_factors_q WHERE sid") {
			// the read-back of the inserted version: visible
			return ormtest.VisibilityRowStub{ScanX: func(dest ...any) error {
				seen := time.Now().Add(time.Hour)
				*dest[0].(**time.Time) = &seen
				return nil
			}}
		}
		return ormtest.ScriptedRow{Values: []any{time.Now().UnixMicro()}}
	}
	if _, err := On(q).AddAdjFactors(context.Background(), []AddAdjFactorsParams{{Sid: 1, SubID: 2, StartMs: 1, Factor: 2}}); err != nil || writes != 1 {
		t.Fatalf("recovery after WAL catchup did not initialize safely: err=%v writes=%d", err, writes)
	}
}

func TestQuestMetadataInitialSeedRejectsSuspendedWAL(t *testing.T) {
	writes := 0
	db := &ormtest.MetadataSeedDB{VisibilityDBStub: ormtest.VisibilityDBStub{ExecX: func(string, ...any) (pgconn.CommandTag, error) {
		writes++
		return pgconn.CommandTag{}, nil
	}}, Read: func(sql string, _ ...any) pgx.Row {
		if !strings.Contains(sql, "wal_tables()") {
			t.Errorf("read max from suspended metadata WAL: %s", sql)
		}
		return ormtest.ScriptedRow{Values: []any{int64(5), int64(5), true}}
	}}
	q := storagetest.TestQueries(t, db, true)
	_, err := On(q).AddAdjFactors(context.Background(), []AddAdjFactorsParams{{Sid: 1, SubID: 2, StartMs: 1, Factor: 2}})
	if err == nil || !strings.Contains(err.Error(), "suspended") || writes != 0 {
		t.Fatalf("suspended metadata WAL accepted: err=%v writes=%d", err, writes)
	}
	if _, err := os.Stat(filepath.Join(q.ProcessLockRoot(), "metadata_adj_factors_q.version")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("suspended snapshot published highwater: %v", err)
	}
}

func TestQuestMetadataInitialSeedQueryErrorPreventsInsert(t *testing.T) {
	want := errors.New("WAL catalog unavailable")
	writes := 0
	db := &ormtest.MetadataSeedDB{
		VisibilityDBStub: ormtest.VisibilityDBStub{ExecX: func(string, ...any) (pgconn.CommandTag, error) {
			writes++
			return pgconn.CommandTag{}, nil
		}},
		Read: func(sql string, _ ...any) pgx.Row {
			if !strings.Contains(sql, "wal_tables()") {
				t.Errorf("read metadata seed after failed WAL query: %s", sql)
			}
			return ormtest.ScriptedRow{Err: want}
		},
	}
	q := storagetest.TestQueries(t, db, true)
	_, err := On(q).AddAdjFactors(context.Background(), []AddAdjFactorsParams{{Sid: 1, SubID: 2, StartMs: 1, Factor: 2}})
	if !errors.Is(err, want) || writes != 0 {
		t.Fatalf("failed WAL query result: err=%v writes=%d", err, writes)
	}
	if _, err := os.Stat(filepath.Join(q.ProcessLockRoot(), "metadata_adj_factors_q.version")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed WAL query published highwater: %v", err)
	}
}
