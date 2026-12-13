package storage

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestStorageCloseConcurrent(t *testing.T) {
	var closed atomic.Int32
	storage := &Storage{closeFn: func() { closed.Add(1) }}
	var calls sync.WaitGroup
	for index := 0; index < 32; index++ {
		calls.Add(1)
		go func() {
			defer calls.Done()
			storage.Close()
		}()
	}
	calls.Wait()
	if closed.Load() != 1 {
		t.Fatalf("pool closed %d times", closed.Load())
	}
}

func TestStorageQueryBackendAndCoordination(t *testing.T) {
	quest := NewStorage(nil, true, "database:first")
	postgres := NewStorage(nil, false, "database:second")
	if !quest.IsQuestDB() || postgres.IsQuestDB() {
		t.Fatal("query backend is not storage-bound")
	}
	if quest.ProcessLockRoot() == postgres.ProcessLockRoot() {
		t.Fatal("independent databases share coordination root")
	}
	if quest.ProcessLockRoot() != NewStorage(nil, true, quest.Identity()).ProcessLockRoot() {
		t.Fatal("same database does not share coordination root")
	}
	if quest.NewQueries(nil).WithTx(nil).Storage() != quest {
		t.Fatal("transaction loses storage binding")
	}
	exchange := &ormtest.ListDateExchange{}
	q := quest.NewQueries(nil).WithExchange(exchange).WithKlineRuntimeOptions(KlineRuntimeOptions{NowMS: 42, ClockValid: true})
	tx := q.WithTx(nil)
	if tx.Exchange != exchange || tx.KlineRuntimeOptions().NowMS != 42 {
		t.Fatal("transaction loses explicit query dependencies")
	}
}

func TestStorageBoundCompactStateAndRewriteIntentAreIsolated(t *testing.T) {
	first := NewStorage(nil, true, t.Name()+":first")
	second := NewStorage(nil, true, t.Name()+":second")
	t.Cleanup(func() {
		_ = os.RemoveAll(first.ProcessLockRoot())
		_ = os.RemoveAll(second.ProcessLockRoot())
	})
	q := first.NewQueries(nil)
	q.MarkTableForCompact("sranges_q", 3)
	first.cpt.mu.Lock()
	firstPending := first.cpt.tables["sranges_q"].pendingRows
	first.cpt.mu.Unlock()
	second.cpt.mu.Lock()
	_, secondSeen := second.cpt.tables["sranges_q"]
	second.cpt.mu.Unlock()
	if firstPending != 3 || secondSeen {
		t.Fatalf("compact state crossed storage owners: first=%d secondSeen=%t", firstPending, secondSeen)
	}

	intent := &qdbx.Intent{Version: 1, Source: "source", Temp: "temp", Backup: "backup"}
	if err := first.swapper().Intents.Save(intent); err != nil {
		t.Fatal(err)
	}
	if got, err := second.swapper().Intents.Load("source"); err != nil || got != nil {
		t.Fatalf("rewrite intent leaked to another storage: intent=%+v err=%v", got, err)
	}
	if got, err := first.swapper().Intents.Load("source"); err != nil || got == nil {
		t.Fatalf("rewrite intent missing from owner storage: intent=%+v err=%v", got, err)
	}
	if err := first.swapper().Intents.Remove("source"); err != nil {
		t.Fatal(err)
	}
}

func TestStorageEnsureSchemaRunsBackendMigrationOncePerIdentity(t *testing.T) {
	var pgCalls, qdbCalls int
	var qdbRoot string
	hooks := WithStorageOptions(func(o *StorageOptions) {
		o.Hooks.RunPgMigrations = func(context.Context, *pgxpool.Pool) *errs.Error {
			pgCalls++
			return nil
		}
		o.Hooks.RunQdbMigrations = func(_ context.Context, s *Storage) *errs.Error {
			qdbCalls++
			qdbRoot = s.ProcessLockRoot()
			return nil
		}
	})
	autoCreate := &config.DatabaseConfig{AutoCreate: true}

	if err := NewStorage(nil, false, "database:ensure-schema-off", hooks).EnsureSchema(context.Background(), &config.DatabaseConfig{}, NoRefSchema()); err != nil {
		t.Fatal(err)
	}
	if pgCalls != 0 {
		t.Fatalf("auto_create=false ran %d migrations", pgCalls)
	}

	pg := NewStorage(nil, false, "database:ensure-schema-pg", hooks)
	for range 2 {
		if err := pg.EnsureSchema(context.Background(), autoCreate, NoRefSchema()); err != nil {
			t.Fatal(err)
		}
	}
	if pgCalls != 1 || qdbCalls != 0 {
		t.Fatalf("timescale schema calls pg=%d qdb=%d", pgCalls, qdbCalls)
	}

	quest := NewStorage(nil, true, "database:ensure-schema-qdb", hooks)
	if err := quest.EnsureSchema(context.Background(), autoCreate, NoRefSchema()); err != nil {
		t.Fatal(err)
	}
	if qdbCalls != 1 || qdbRoot != quest.ProcessLockRoot() {
		t.Fatalf("questdb schema calls=%d root=%q want %q", qdbCalls, qdbRoot, quest.ProcessLockRoot())
	}
}

func TestStorageEnsureSchemaRetriesAfterFailure(t *testing.T) {
	calls := 0
	storage := NewStorage(nil, false, "database:ensure-schema-retry", WithStorageOptions(func(o *StorageOptions) {
		o.Hooks.RunPgMigrations = func(context.Context, *pgxpool.Pool) *errs.Error {
			calls++
			if calls == 1 {
				return errs.NewMsg(core.ErrDbExecFail, "migration failed")
			}
			return nil
		}
	}))
	autoCreate := &config.DatabaseConfig{AutoCreate: true}
	if err := storage.EnsureSchema(context.Background(), autoCreate, NoRefSchema()); err == nil {
		t.Fatal("expected first migration failure")
	}
	if err := storage.EnsureSchema(context.Background(), autoCreate, NoRefSchema()); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("failed migration was cached, calls=%d", calls)
	}
}

// A process that does not say which reference tables it needs must not get a schema without them.
func TestEnsureSchemaRequiresRefSchemaSteps(t *testing.T) {
	ran := false
	storage := NewStorage(nil, false, "database:ref-steps", WithStorageOptions(func(o *StorageOptions) {
		o.Hooks.RunPgMigrations = func(context.Context, *pgxpool.Pool) *errs.Error { ran = true; return nil }
	}))
	err := storage.EnsureSchema(context.Background(), &config.DatabaseConfig{AutoCreate: true}, nil)
	if err == nil || ran {
		t.Fatalf("EnsureSchema without reference steps = %v (migrations ran %v), want an error before any DDL", err, ran)
	}
	if err := storage.EnsureSchema(context.Background(), &config.DatabaseConfig{AutoCreate: true}, NoRefSchema()); err != nil || !ran {
		t.Fatalf("EnsureSchema with an explicit empty step list = %v (ran %v)", err, ran)
	}
}
