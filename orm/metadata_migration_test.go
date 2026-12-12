package orm

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestQuestDuplicateBarTimestampColumnIsRetryable(t *testing.T) {
	if !isQuestDuplicateColumnErr(errors.New("column 'bar_ts' already exists")) {
		t.Fatal("bar_ts ADD interrupted before version marker cannot be retried")
	}
	if isQuestDuplicateColumnErr(errors.New("column 'bar_ts' not found")) || isQuestDuplicateColumnErr(errors.New("table already exists")) {
		t.Fatal("unrelated schema failure misclassified as duplicate column")
	}
}

// questLatestMigration is the last version section of sql/qdb_migrations.sql the metadata tests replay
// (8: the bar table families, whose Go hook finds no kline table in this double; 9: adjustment factors and
// corporate actions).
const questLatestMigration = int64(9)

type metadataMigrationDB struct {
	barColumn, exists, failMarker bool
	addCount                      int
	versions                      []int64
	ddlErr                        error
}

// The version 8 hook probes for the former kline tables: this database has none.
func (db *metadataMigrationDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("unexpected Query")
}

func (db *metadataMigrationDB) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	switch {
	case strings.HasPrefix(sql, "SELECT count(*) FROM tables() WHERE table_name"), strings.HasPrefix(sql, "SELECT count(*) FROM sranges_q"):
		return fakeRow{vals: []any{int64(0)}}
	case strings.HasPrefix(sql, "SELECT table_row_count"):
		return fakeRow{vals: []any{int64(0), int64(0), int64(1), int64(1), false}}
	}
	return fakeRow{err: errors.New("unexpected QueryRow: " + sql)}
}

func (db *metadataMigrationDB) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if strings.HasPrefix(sql, "CREATE TABLE IF NOT EXISTS kline_un_q") && !db.exists {
		db.exists = true
		db.barColumn = strings.Contains(sql, "bar_ts")
	}
	if strings.HasPrefix(sql, "ALTER TABLE kline_un_q ADD COLUMN bar_ts") {
		db.addCount++
		if db.ddlErr != nil {
			return pgconn.CommandTag{}, db.ddlErr
		}
		if db.barColumn {
			return pgconn.CommandTag{}, errors.New("column 'bar_ts' already exists")
		}
		db.barColumn = true
	}
	if strings.HasPrefix(sql, "insert into schema_migrations") {
		if db.failMarker {
			db.failMarker = false
			return pgconn.CommandTag{}, errors.New("interrupted before migration marker")
		}
		db.versions = append(db.versions, args[0].(int64))
	}
	return pgconn.CommandTag{}, nil
}

func TestQuestMetadataMigrationFreshAndUpgrade(t *testing.T) {
	for _, start := range []int64{0, 4} {
		db := &metadataMigrationDB{exists: start == 4}
		got, err := testStorage(t, true).applyQuestDBMigrations(context.Background(), db, ddlQdbMigrations, start)
		if err != nil || got != questLatestMigration || !db.barColumn || db.addCount != 1 {
			t.Fatalf("migration from %d: version=%d bar_ts=%v adds=%d err=%v", start, got, db.barColumn, db.addCount, err)
		}
	}
}

func TestQuestMetadataMigrationResumesAfterAddBeforeVersionMarker(t *testing.T) {
	db := &metadataMigrationDB{exists: true, failMarker: true}
	got, err := testStorage(t, true).applyQuestDBMigrations(context.Background(), db, ddlQdbMigrations, 4)
	if err == nil || got != 4 || !db.barColumn || len(db.versions) != 0 {
		t.Fatalf("interrupted ADD: version=%d column=%v versions=%v err=%v", got, db.barColumn, db.versions, err)
	}
	got, err = testStorage(t, true).applyQuestDBMigrations(context.Background(), db, ddlQdbMigrations, 4)
	if err != nil || got != questLatestMigration || db.addCount != 2 || !slices.Equal(db.versions, []int64{5, 6, 7, 8, 9}) {
		t.Fatalf("retry ADD: version=%d adds=%d versions=%v err=%v", got, db.addCount, db.versions, err)
	}
}

func TestQuestMetadataMigrationDoesNotRecordFailedDDL(t *testing.T) {
	want := errors.New("column 'bar_ts' cannot be added: permission denied")
	db := &metadataMigrationDB{exists: true, ddlErr: want}
	got, err := testStorage(t, true).applyQuestDBMigrations(context.Background(), db, ddlQdbMigrations, 4)
	if !errors.Is(err, want) || got != 4 || db.barColumn || len(db.versions) != 0 {
		t.Fatalf("failed ADD accepted: version=%d column=%v versions=%v err=%v", got, db.barColumn, db.versions, err)
	}
}

func TestQuestMetadataEnsureCreatesCurrentSchemaAfterTableLoss(t *testing.T) {
	db := &metadataMigrationDB{}
	got, err := testStorage(t, true).applyQuestDBMigrations(context.Background(), db, ddlQdbMigrations, questLatestMigration)
	if err != nil || got != questLatestMigration || db.exists {
		t.Fatalf("already applied migration replayed: version=%d exists=%v err=%v", got, db.exists, err)
	}
	if err := ensureQuestDBCreateTables(context.Background(), db, ddlQdbMigrations); err != nil {
		t.Fatal(err)
	}
	if !db.exists || !db.barColumn || db.addCount != 0 {
		t.Fatalf("missing table restored without current schema: %+v", db)
	}
}

func TestQuestMetadataMigrationContinuesAfterDuplicateAndRetainsLaterFailure(t *testing.T) {
	ddl := "-- version 6\nALTER TABLE kline_un_q ADD COLUMN bar_ts TIMESTAMP;\nUPDATE metadata_probe SET ready = true;"
	for _, failLater := range []bool{false, true} {
		laterCalled, markerWritten := false, false
		want := errors.New("later migration step failed")
		db := &rewriteExecStub{exec: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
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
		got, err := testStorage(t, true).applyQuestDBMigrations(context.Background(), db, ddl, 5)
		if !laterCalled || markerWritten == failLater || (failLater && (!errors.Is(err, want) || got != 5)) || (!failLater && (err != nil || got != 6)) {
			t.Fatalf("later step skipped/marked despite failure: fail=%v called=%v marker=%v version=%d err=%v", failLater, laterCalled, markerWritten, got, err)
		}
	}
}

func TestQuestMetadataMigrationRejectsNonAddDuplicateError(t *testing.T) {
	want := errors.New("duplicate column")
	db := &rewriteExecStub{exec: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
		return pgconn.CommandTag{}, want
	}}
	got, err := testStorage(t, true).applyQuestDBMigrations(context.Background(), db, "-- version 6\nSELECT 1;", 5)
	if got != 5 || !errors.Is(err, want) {
		t.Fatalf("non-ADD duplicate error ignored: version=%d err=%v", got, err)
	}
}
