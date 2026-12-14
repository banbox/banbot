package storage

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
)

// The plan of a fresh TimescaleDB database and the migration run on it list the same units, a destructive
// pending step is refused without database.migrate (nothing runs, nothing is deleted), and runs with it.
func TestRealDBTimescalePlanMatchesRunAndGatesDestructiveSteps(t *testing.T) {
	pool := ormtest.RealPgPrivateDB(t)
	ctx := context.Background()
	var ran [][2]int64
	st := NewStorage(pool, false, ormtest.StorageIdentity(t), WithStorageOptions(func(o *StorageOptions) {
		o.Hooks.MigrationUnitApplied = func(v int64, seq int) { ran = append(ran, [2]int64{v, int64(seq)}) }
	}))
	t.Cleanup(func() { _ = st.Close })

	plan, err := st.PlanMigrations(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if plan.CurrentVersion != 0 || plan.RequiresMigrate || len(plan.Pending) == 0 {
		t.Fatalf("fresh plan = %+v", plan)
	}
	// auto_create off creates nothing: an empty database is refused as migration-required, and stays empty
	if err := st.EnsureSchema(ctx, &config.DatabaseConfig{}, NoRefSchema()); !errors.Is(err, orm.ErrMigrationRequired) {
		t.Fatalf("empty database without auto_create: %v, want ErrMigrationRequired", err)
	}
	if ok := ormtest.PgScalar[bool](t, pool, `SELECT to_regclass('public.schema_migrations') IS NOT NULL`); ok {
		t.Fatal("the refusal created the schema")
	}
	cfg := &config.DatabaseConfig{AutoCreate: true}
	if err := st.EnsureSchema(ctx, cfg, NoRefSchema()); err != nil {
		t.Fatalf("a fresh database must migrate without the opt-in: %v", err)
	}
	if err := NewStorage(pool, false, ormtest.StorageIdentity(t)).EnsureSchema(ctx, &config.DatabaseConfig{}, NoRefSchema()); err != nil {
		t.Fatalf("a database with the schema needs no auto_create: %v", err)
	}
	if got := plannedUnits(plan); !reflect.DeepEqual(got, ran) {
		t.Fatalf("plan units %v != executed units %v", got, ran)
	}
	after, err := st.PlanMigrations(ctx)
	if err != nil || len(after.Pending) != 0 || after.CurrentVersion != plan.TargetVersion {
		t.Fatalf("plan after migrating = %+v err=%v", after, err)
	}

	// Rewind to just before the version that deletes adjustment factors.
	ormtest.PgExec(t, pool, `INSERT INTO adj_factors (sid, sub_id, start_ms, factor) VALUES (1, 0, 1, 1)`)
	ormtest.PgExec(t, pool, `DELETE FROM schema_migrations WHERE version >= 14`)
	again := NewStorage(pool, false, ormtest.StorageIdentity(t))
	plan, err = again.PlanMigrations(ctx)
	if err != nil {
		t.Fatal(err)
	}
	blocking := plan.Blocking()
	if len(blocking) != 1 || blocking[0].Version != 14 || blocking[0].Kind != StepDelete || blocking[0].AffectedRows == nil || *blocking[0].AffectedRows != 1 {
		t.Fatalf("blocking steps = %+v", blocking)
	}
	if err := again.EnsureSchema(ctx, cfg, NoRefSchema()); !errors.Is(err, orm.ErrMigrationRequired) {
		t.Fatalf("EnsureSchema err = %v, want ErrMigrationRequired", err)
	}
	if n := ormtest.PgScalar[int64](t, pool, `SELECT count(*) FROM adj_factors`); n != 1 {
		t.Fatalf("a refused migration deleted rows: %d left", n)
	}
	if v := ormtest.PgScalar[int64](t, pool, `SELECT max(version) FROM schema_migrations`); v != 13 {
		t.Fatalf("a refused migration recorded version %d", v)
	}
	cfg.Migrate = true
	if err := again.EnsureSchema(ctx, cfg, NoRefSchema()); err != nil {
		t.Fatalf("migrate=true: %v", err)
	}
	if n := ormtest.PgScalar[int64](t, pool, `SELECT count(*) FROM adj_factors`); n != 0 {
		t.Fatalf("version 14 did not clear adj_factors: %d rows", n)
	}
}

// QuestDB: the plan of an up-to-date database is empty and a destructive pending step is gated through the
// same planner (the schema_migrations rows of QuestDB cannot be rewound, so the pending case runs on the
// scripted probe in TestPlanGateCountsDestructiveRows).
func TestRealDBQuestPlanOfCurrentSchemaIsEmpty(t *testing.T) {
	st, _ := RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	plan, err := st.PlanMigrations(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Pending) != 0 || plan.RequiresMigrate || plan.CurrentVersion != plan.TargetVersion || plan.Backend != "questdb" {
		t.Fatalf("plan = %+v", plan)
	}
	cfg, _ := ormtest.RealDBConfig(t, ormtest.RealDBQuestEnv, "questdb")
	// an initialised QuestDB passes the auto_create-off check; the empty case is TestRequireSchemaPresent
	if err := st.EnsureSchema(context.Background(), &config.DatabaseConfig{}, NoRefSchema()); err != nil {
		t.Fatalf("initialised QuestDB without auto_create: %v", err)
	}
	cfg.Migrate = false
	if err := st.requireMigrateOptIn(context.Background(), cfg.Migrate); err != nil {
		t.Fatalf("an up-to-date database needs no opt-in: %v", err)
	}
}
