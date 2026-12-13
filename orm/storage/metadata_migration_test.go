package storage

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestQuestDuplicateBarTimestampColumnIsRetryable(t *testing.T) {
	if !IsQuestDuplicateColumnErr(errors.New("column 'bar_ts' already exists")) {
		t.Fatal("bar_ts ADD interrupted before version marker cannot be retried")
	}
	if IsQuestDuplicateColumnErr(errors.New("column 'bar_ts' not found")) || IsQuestDuplicateColumnErr(errors.New("table already exists")) {
		t.Fatal("unrelated schema failure misclassified as duplicate column")
	}
}

func TestQuestMetadataMigrationFreshAndUpgrade(t *testing.T) {
	for _, start := range []int64{0, 4} {
		db := &ormtest.MetadataMigrationDB{Exists: start == 4}
		got, err := newTestStorage(t, true).applyQuestDBMigrations(context.Background(), db, DdlQdbMigrations, start)
		if err != nil || got != ormtest.QuestLatestMigration || !db.BarColumn || db.AddCount != 1 {
			t.Fatalf("migration from %d: version=%d bar_ts=%v adds=%d err=%v", start, got, db.BarColumn, db.AddCount, err)
		}
	}
}

func TestQuestMetadataMigrationResumesAfterAddBeforeVersionMarker(t *testing.T) {
	db := &ormtest.MetadataMigrationDB{Exists: true, FailMarker: true}
	got, err := newTestStorage(t, true).applyQuestDBMigrations(context.Background(), db, DdlQdbMigrations, 4)
	if err == nil || got != 4 || !db.BarColumn || len(db.Versions) != 0 {
		t.Fatalf("interrupted ADD: version=%d column=%v versions=%v err=%v", got, db.BarColumn, db.Versions, err)
	}
	got, err = newTestStorage(t, true).applyQuestDBMigrations(context.Background(), db, DdlQdbMigrations, 4)
	if err != nil || got != ormtest.QuestLatestMigration || db.AddCount != 2 || !slices.Equal(db.Versions, []int64{5, 6, 7, 8, 9}) {
		t.Fatalf("retry ADD: version=%d adds=%d versions=%v err=%v", got, db.AddCount, db.Versions, err)
	}
}

func TestQuestMetadataMigrationDoesNotRecordFailedDDL(t *testing.T) {
	want := errors.New("column 'bar_ts' cannot be added: permission denied")
	db := &ormtest.MetadataMigrationDB{Exists: true, DdlErr: want}
	got, err := newTestStorage(t, true).applyQuestDBMigrations(context.Background(), db, DdlQdbMigrations, 4)
	if !errors.Is(err, want) || got != 4 || db.BarColumn || len(db.Versions) != 0 {
		t.Fatalf("failed ADD accepted: version=%d column=%v versions=%v err=%v", got, db.BarColumn, db.Versions, err)
	}
}

func TestQuestMetadataEnsureCreatesCurrentSchemaAfterTableLoss(t *testing.T) {
	db := &ormtest.MetadataMigrationDB{}
	got, err := newTestStorage(t, true).applyQuestDBMigrations(context.Background(), db, DdlQdbMigrations, ormtest.QuestLatestMigration)
	if err != nil || got != ormtest.QuestLatestMigration || db.Exists {
		t.Fatalf("already applied migration replayed: version=%d exists=%v err=%v", got, db.Exists, err)
	}
	if err := EnsureQuestDBCreateTables(context.Background(), db, DdlQdbMigrations); err != nil {
		t.Fatal(err)
	}
	if !db.Exists || !db.BarColumn || db.AddCount != 0 {
		t.Fatalf("missing table restored without current schema: %+v", db)
	}
}

func TestQuestMetadataMigrationContinuesAfterDuplicateAndRetainsLaterFailure(t *testing.T) {
	ddl := "-- version 6\nALTER TABLE kline_un_q ADD COLUMN bar_ts TIMESTAMP;\nUPDATE metadata_probe SET ready = true;"
	for _, failLater := range []bool{false, true} {
		laterCalled, markerWritten := false, false
		want := errors.New("later migration step failed")
		db := &ormtest.RewriteExecStub{ExecX: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			if strings.HasPrefix(sql, "ALTER TABLE") {
				return pgconn.CommandTag{}, errors.New("column 'bar_ts' already exists")
			}
			if strings.HasPrefix(sql, "UPDATE metadata_probe") {
				laterCalled = true
				if failLater {
					return pgconn.CommandTag{}, want
				}
			}
			if strings.HasPrefix(sql, "insert into schema_migrations") {
				markerWritten = true
			}
			return pgconn.CommandTag{}, nil
		}}
		got, err := newTestStorage(t, true).applyQuestDBMigrations(context.Background(), db, ddl, 5)
		if !laterCalled || markerWritten == failLater || (failLater && (!errors.Is(err, want) || got != 5)) || (!failLater && (err != nil || got != 6)) {
			t.Fatalf("later step skipped/marked despite failure: fail=%v called=%v marker=%v version=%d err=%v", failLater, laterCalled, markerWritten, got, err)
		}
	}
}

func TestQuestMetadataMigrationRejectsNonAddDuplicateError(t *testing.T) {
	want := errors.New("duplicate column")
	db := &ormtest.RewriteExecStub{ExecX: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
		return pgconn.CommandTag{}, want
	}}
	got, err := newTestStorage(t, true).applyQuestDBMigrations(context.Background(), db, "-- version 6\nSELECT 1;", 5)
	if got != 5 || !errors.Is(err, want) {
		t.Fatalf("non-ADD duplicate error ignored: version=%d err=%v", got, err)
	}
}
