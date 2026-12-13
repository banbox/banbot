package storage

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/qdbx"
)

// The package's own tests cannot import storagetest (it imports this package), so they carry the few fixtures
// storagetest also offers to other packages; the database-free parts live in ormtest.

func newTestStorage(t testing.TB, questDB bool, opts ...StorageOption) *Storage {
	t.Helper()
	st := NewStorage(nil, questDB, ormtest.StorageIdentity(t), opts...)
	t.Cleanup(func() { _ = os.RemoveAll(st.ProcessLockRoot()) })
	return st
}

func WithVisibilityPoll(poll qdbx.PollFunc) StorageOption {
	return WithStorageOptions(func(o *StorageOptions) { o.Visibility.Poll = poll })
}

func CompactWaitScript(checks int) StorageOption {
	return WithVisibilityPoll(ormtest.ScriptedPoll(checks))
}

func RealDBOpen(t *testing.T, env, dbType string) (*Storage, string) {
	t.Helper()
	dbCfg, dataDir := ormtest.RealDBConfig(t, env, dbType)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	st, err := OpenStorage(ctx, dbCfg, dataDir)
	if err != nil {
		t.Fatalf("open %s: %v", dbType, err)
	}
	t.Cleanup(st.Close)
	if st.IsQuestDB() != (dbType == "questdb") {
		t.Fatalf("storage backend questdb=%v, want %s", st.IsQuestDB(), dbType)
	}
	if err := st.EnsureSchema(ctx, dbCfg, NoRefSchema()); err != nil {
		t.Fatalf("ensure %s schema: %v", dbType, err)
	}
	return st, dataDir
}

func newTestQueries(t testing.TB, db DBTX, questDB bool, opts ...StorageOption) *Queries {
	t.Helper()
	st := newTestStorage(t, questDB, opts...)
	return st.NewQueries(db).WithKlineRuntimeOptions(NewKlineRuntimeOptions(&core.State{}, &config.Config{}, 1_700_000_000_000, st))
}
