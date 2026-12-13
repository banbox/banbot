package storage

import (
	"context"
	"sync"
	"testing"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Several processes that start against the same PostgreSQL/TimescaleDB database run the schema setup at the
// same time. Each "process" here is its own pool. Without the schema advisory lock the setups raced on the
// catalogs ("tuple concurrently updated" from CREATE OR REPLACE FUNCTION and the compression settings, duplicate
// pg_type keys from CREATE TABLE IF NOT EXISTS).
func TestRealDBPgConcurrentSchemaSetup(t *testing.T) {
	first := ormtest.RealPgPrivateDB(t)
	ctx := context.Background()
	const procs = 8
	pools := []*pgxpool.Pool{first}
	for len(pools) < procs {
		pool, err := pgxpool.New(ctx, first.Config().ConnString())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		pools = append(pools, pool)
	}
	setupAll := func(stage string) {
		t.Helper()
		var wg sync.WaitGroup
		errs := make([]error, len(pools))
		start := make(chan struct{})
		for i, pool := range pools {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if err := runPgMigrations(ctx, pool); err != nil {
					errs[i] = err
				}
			}()
		}
		close(start)
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("%s: process %d: %v", stage, i, err)
			}
		}
	}
	// an empty database: base schema, every migration, bar tables and compression, all at once
	setupAll("fresh database")
	latest := ormtest.RealDBLatestVersion(DdlPgMigrations)
	if v := ormtest.PgScalar[int64](t, first, `SELECT max(version) FROM schema_migrations`); v != latest {
		t.Fatalf("schema version %d, want %d", v, latest)
	}
	if n := ormtest.PgScalar[int64](t, first, `SELECT count(*) FROM schema_migrations`); n != ormtest.PgScalar[int64](t, first, `SELECT count(DISTINCT version) FROM schema_migrations`) {
		t.Fatalf("a migration version was recorded twice (%d rows)", n)
	}
	ormtest.AssertPgBarColumns(t, first)
	assertPgBarHypertables(t, first)

	// an up-to-date database (the usual start): the setup changes no catalog row, so nothing can collide
	const nowFuncVersion = `SELECT xmin::text FROM pg_proc WHERE proname = 'banbot_now_ms'`
	before := ormtest.PgScalar[string](t, first, nowFuncVersion)
	for round := 0; round < 5; round++ {
		setupAll("up-to-date database")
	}
	if after := ormtest.PgScalar[string](t, first, nowFuncVersion); after != before {
		t.Fatalf("the setup of an up-to-date database rewrote banbot_now_ms (xmin %s -> %s)", before, after)
	}
	if held := ormtest.PgScalar[int64](t, first, `SELECT count(*) FROM pg_locks WHERE locktype = 'advisory'`); held != 0 {
		t.Fatalf("%d advisory locks are still held after the setups returned", held)
	}
}
