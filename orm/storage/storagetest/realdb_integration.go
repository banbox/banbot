package storagetest

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
)

// realDBOpen opens the server named by env through the production path and makes sure its schema is current.
func RealDBOpen(t *testing.T, env, dbType string) (*storage.Storage, string) {
	t.Helper()
	dbCfg, dataDir := ormtest.RealDBConfig(t, env, dbType)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	st, err := storage.OpenStorage(ctx, dbCfg, dataDir)
	if err != nil {
		t.Fatalf("open %s: %v", dbType, err)
	}
	t.Cleanup(st.Close)
	if st.IsQuestDB() != (dbType == "questdb") {
		t.Fatalf("storage backend questdb=%v, want %s", st.IsQuestDB(), dbType)
	}
	if err := st.EnsureSchema(ctx, dbCfg, KitRefSteps); err != nil {
		t.Fatalf("ensure %s schema: %v", dbType, err)
	}
	return st, dataDir
}

func RealDBQuestTables(t *testing.T, storage *storage.Storage) map[string][2]bool {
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
var KitRefSteps = storage.NoRefSchema()
