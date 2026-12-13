package storage

import (
	"context"
	"errors"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestIsReadOnlySQL(t *testing.T) {
	reads := []string{
		"SELECT 1", "  select * from t", "-- c\nSELECT 1", "/* c */ select 1", "(SELECT 1)", "SHOW TABLES",
		"EXPLAIN SELECT 1", "WITH x AS (SELECT 1) SELECT * FROM x", "BEGIN", "COMMIT", "SET search_path = x",
		"SELECT update_ms FROM t", "VALUES (1)",
	}
	writes := []string{
		"INSERT INTO t VALUES (1)", "update t set a = 1", "DELETE FROM t", "TRUNCATE TABLE t", "DROP TABLE t",
		"CREATE TABLE t (a int)", "ALTER TABLE t ADD COLUMN b int", "RENAME TABLE a TO b", "COPY t FROM stdin",
		"WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x", "WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d",
		"SELECT * INTO t2 FROM t", "VACUUM t", "", "DO $$ BEGIN END $$", "CALL f()",
	}
	for _, sql := range reads {
		if !IsReadOnlySQL(sql) {
			t.Errorf("%q must be a read", sql)
		}
	}
	for _, sql := range writes {
		if IsReadOnlySQL(sql) {
			t.Errorf("%q must be refused", sql)
		}
	}
}

// recordDB counts the statements that reach the driver.
type recordDB struct{ calls []string }

func (d *recordDB) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	d.calls = append(d.calls, sql)
	return pgconn.CommandTag{}, nil
}
func (d *recordDB) Query(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
	d.calls = append(d.calls, sql)
	return nil, errors.New("recordDB: no rows")
}
func (d *recordDB) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	d.calls = append(d.calls, sql)
	return rejectedRow{errors.New("recordDB: no row")}
}
func (d *recordDB) CopyFrom(_ context.Context, _ pgx.Identifier, _ []string, _ pgx.CopyFromSource) (int64, error) {
	d.calls = append(d.calls, "COPY")
	return 0, nil
}

func TestReadOnlyStorageRefusesEveryWritePath(t *testing.T) {
	for _, quest := range []bool{false, true} {
		name := map[bool]string{false: "timescale", true: "questdb"}[quest]
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			st := newTestStorage(t, quest, ReadOnly())
			if !st.ReadOnly() {
				t.Fatal("ReadOnly option not applied")
			}
			db := &recordDB{}
			q := st.NewQueries(db)

			if _, err := q.DB.Exec(ctx, "SELECT 1"); err != nil {
				t.Fatalf("a read was refused: %v", err)
			}
			if len(db.calls) != 1 {
				t.Fatalf("the read did not reach the driver: %v", db.calls)
			}
			db.calls = nil
			if _, err := q.DB.Exec(ctx, "INSERT INTO t VALUES (1)"); !errors.Is(err, orm.ErrReadOnly) {
				t.Fatalf("INSERT err = %v, want ErrReadOnly", err)
			}
			if err := q.DB.QueryRow(ctx, "INSERT INTO t VALUES (1) RETURNING a").Scan(new(int)); !errors.Is(err, orm.ErrReadOnly) {
				t.Fatalf("INSERT RETURNING err = %v", err)
			}
			if _, err := q.DB.Query(ctx, "DELETE FROM t"); !errors.Is(err, orm.ErrReadOnly) {
				t.Fatalf("DELETE query err = %v", err)
			}
			if _, err := q.DB.CopyFrom(ctx, pgx.Identifier{"t"}, nil, nil); !errors.Is(err, orm.ErrReadOnly) {
				t.Fatalf("CopyFrom err = %v", err)
			}
			if err := q.Exec(ctx, "DROP TABLE t"); err == nil || !errors.Is(err, orm.ErrReadOnly) {
				t.Fatalf("Queries.Exec DROP err = %v", err)
			}
			if _, err := st.Backend().BulkInsert(ctx, q, &BulkInsert{Table: "t", Cols: []string{"a"}, TimeCol: -1,
				Source: func() RowSource { return nil }}); !errors.Is(err, orm.ErrReadOnly) {
				t.Fatalf("BulkInsert err = %v", err)
			}
			if len(db.calls) != 0 {
				t.Fatalf("refused statements reached the driver: %v", db.calls)
			}

			// Schema setup refuses before it looks at the configuration or the hooks.
			ran := false
			hooked := newTestStorage(t, quest, ReadOnly(), WithStorageOptions(func(o *StorageOptions) {
				o.Hooks.RunPgMigrations = func(context.Context, *pgxpool.Pool) *errs.Error { ran = true; return nil }
				o.Hooks.RunQdbMigrations = func(context.Context, *Storage) *errs.Error { ran = true; return nil }
			}))
			for _, cfg := range []*config.DatabaseConfig{{AutoCreate: true}, {AutoCreate: false}, {AutoCreate: true, Migrate: true}} {
				if err := hooked.EnsureSchema(ctx, cfg, NoRefSchema()); !errors.Is(err, orm.ErrReadOnly) {
					t.Fatalf("EnsureSchema(%+v) err = %v, want ErrReadOnly", cfg, err)
				}
			}
			if ran {
				t.Fatal("a migration hook ran on a read-only storage")
			}
			if err := st.RunQdbMigrations(ctx); !errors.Is(err, orm.ErrReadOnly) {
				t.Fatalf("RunQdbMigrations err = %v", err)
			}
			if !errors.Is(orm.ReadOnlyErr("x"), orm.ErrReadOnly) {
				t.Fatal("ReadOnlyErr is not an ErrReadOnly")
			}

			// A transaction handle of the same storage stays guarded.
			txq := q.WithTx(nil)
			if _, ok := txq.DB.(*SubQueries); !ok {
				t.Fatalf("WithTx handle is %T, not guarded", txq.DB)
			}

			// A writable storage hands the raw handle through.
			rw := newTestStorage(t, quest)
			if _, ok := rw.NewQueries(db).DB.(*recordDB); !ok {
				t.Fatal("a writable storage must not wrap the handle")
			}
		})
	}
}
