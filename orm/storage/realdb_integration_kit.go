package storage

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
)

// realDBOpen opens the server named by env through the production path and makes sure its schema is current.
func RealDBOpen(t *testing.T, env, dbType string) (*Storage, string) {
	t.Helper()
	testutil.RequireIntegration(t)
	url := os.Getenv(env)
	if url == "" {
		t.Skipf("set %s to run this test against a real %s", env, dbType)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dataDir := orm.RealDBDataDir(t)
	dbCfg := &config.DatabaseConfig{Url: url, DbType: dbType, AutoCreate: true, MaxPoolSize: 30}
	storage, err := OpenStorage(ctx, dbCfg, dataDir)
	if err != nil {
		t.Fatalf("open %s: %v", dbType, err)
	}
	t.Cleanup(storage.Close)
	if storage.IsQuestDB() != (dbType == "questdb") {
		t.Fatalf("storage backend questdb=%v, want %s", storage.IsQuestDB(), dbType)
	}
	if err := storage.EnsureSchema(ctx, dbCfg, KitRefSteps); err != nil {
		t.Fatalf("ensure %s schema: %v", dbType, err)
	}
	return storage, dataDir
}

func RealDBQuestTables(t *testing.T, storage *Storage) map[string][2]bool {
	t.Helper()
	rows, err := storage.Pool().Query(context.Background(), `SELECT table_name, walEnabled, dedup FROM tables()`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := make(map[string][2]bool)
	for rows.Next() {
		var name string
		var wal, dedup bool
		if err := rows.Scan(&name, &wal, &dedup); err != nil {
			t.Fatal(err)
		}
		out[name] = [2]bool{wal, dedup}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// KitRefSteps are the reference-table schema steps the real-database fixtures ensure; the test mains of the
// packages that own such tables (orm/fin, orm/refdata) set them.
var KitRefSteps = NoRefSchema()
