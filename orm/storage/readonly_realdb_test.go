package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
)

// openReadOnly opens the real database named by env a second time, read-only, after a writable storage made
// sure its schema is current.
func openReadOnly(t *testing.T, env, dbType string) (*Storage, *Storage) {
	t.Helper()
	rw, dataDir := RealDBOpen(t, env, dbType)
	cfg, _ := ormtest.RealDBConfig(t, env, dbType)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	ro, err := OpenStorage(ctx, cfg, dataDir, ReadOnly())
	if err != nil {
		t.Fatalf("open read-only %s: %v", dbType, err)
	}
	t.Cleanup(ro.Close)
	if !ro.ReadOnly() || ro.IsQuestDB() != rw.IsQuestDB() {
		t.Fatalf("read-only storage: ro=%v quest=%v", ro.ReadOnly(), ro.IsQuestDB())
	}
	return ro, rw
}

func roRealDBChecks(t *testing.T, ro *Storage, countSQL, probeTable string) {
	ctx := context.Background()
	cfg, _ := ormtest.RealDBConfig(t, map[bool]string{true: ormtest.RealDBQuestEnv, false: ormtest.RealDBPgEnv}[ro.IsQuestDB()], "")
	q, conn, err := ro.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()

	var n int64
	if err := q.DB.QueryRow(ctx, countSQL).Scan(&n); err != nil {
		t.Fatalf("read on a read-only storage: %v", err)
	}
	if _, err := q.DB.Exec(ctx, "CREATE TABLE "+probeTable+" (a int)"); !errors.Is(err, orm.ErrReadOnly) {
		t.Fatalf("CREATE TABLE err = %v, want ErrReadOnly", err)
	}
	if err := q.Exec(ctx, "DELETE FROM schema_migrations"); !errors.Is(err, orm.ErrReadOnly) {
		t.Fatalf("DELETE err = %v, want ErrReadOnly", err)
	}
	if err := ro.EnsureSchema(ctx, cfg, NoRefSchema()); !errors.Is(err, orm.ErrReadOnly) {
		t.Fatalf("EnsureSchema err = %v, want ErrReadOnly", err)
	}
	if _, err := ro.Backend().BulkInsert(ctx, q, &BulkInsert{Table: probeTable, Cols: []string{"a"}, TimeCol: -1,
		Source: func() RowSource { return nil }}); !errors.Is(err, orm.ErrReadOnly) {
		t.Fatalf("BulkInsert err = %v, want ErrReadOnly", err)
	}
	// The plan only reads: it works on a read-only storage and finds an up-to-date schema.
	plan, perr := ro.PlanMigrations(ctx)
	if perr != nil {
		t.Fatalf("plan on a read-only storage: %v", perr)
	}
	if len(plan.Pending) != 0 || plan.RequiresMigrate || plan.CurrentVersion != plan.TargetVersion {
		t.Fatalf("up-to-date schema plans work: %+v", plan)
	}
	var exists bool
	if err := q.DB.QueryRow(ctx, existsSQL(ro.IsQuestDB()), probeTable).Scan(&exists); err != nil || exists {
		t.Fatalf("probe table exists=%v err=%v", exists, err)
	}
}

func existsSQL(quest bool) string {
	if quest {
		return `SELECT count(*) > 0 FROM tables() WHERE table_name = $1`
	}
	return `SELECT to_regclass($1) IS NOT NULL`
}

func TestRealDBReadOnlyTimescale(t *testing.T) {
	ro, _ := openReadOnly(t, ormtest.RealDBPgEnv, "timescale")
	roRealDBChecks(t, ro, `SELECT count(*) FROM instrument`, "ro_probe_pg")
	// The server itself refuses a write that bypasses every guard of the storage.
	_, err := ro.Pool().Exec(context.Background(), "CREATE TABLE ro_probe_pg_direct (a int)")
	if !errors.Is(err, orm.ErrReadOnly) && KindOf(err) != orm.ErrReadOnly {
		t.Fatalf("direct pool write err = %v, want the server's read-only error", err)
	}
}

func TestRealDBReadOnlyQuest(t *testing.T) {
	ro, _ := openReadOnly(t, ormtest.RealDBQuestEnv, "questdb")
	roRealDBChecks(t, ro, `SELECT count(*) FROM instrument_q`, "ro_probe_q")
	ro.StartCompactWorker(context.Background()) // refused silently: no worker may write
}
