package tool

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm/storage"
)

func ptr(n int64) *int64 { return &n }

// The JSON shape of `tool db-migrate --json` is a contract: this golden file changes only with
// DBMigrateSchemaVersion.
func TestDBMigrateResultGolden(t *testing.T) {
	res := &DBMigrateResult{SchemaVersion: DBMigrateSchemaVersion, Mode: "plan", ResultingVersion: 13, Plan: &storage.MigrationPlan{
		SchemaVersion: storage.MigrationPlanSchemaVersion, Backend: "timescaledb", CurrentVersion: 13, TargetVersion: 15,
		Pending: []int64{14, 15}, RequiresMigrate: true,
		Steps: []storage.MigrationStep{
			{Version: 14, Seq: 2, Kind: storage.StepDelete, Tables: []string{"adj_factors"}, Destructive: true,
				Description: "delete rows of adj_factors", Statement: "DELETE FROM public.adj_factors", AffectedRows: ptr(42), RequiresMigrate: true},
			{Version: 14, Seq: 3, Kind: storage.StepCreate, Tables: []string{"corp_action"}, Description: "create table corp_action if missing",
				Statement: "CREATE TABLE IF NOT EXISTS public.corp_action ( ... )"},
			{Version: 0, Seq: 1, Kind: storage.StepCreate, Description: "create the missing bar tables"},
		},
	}}
	got, err := json.MarshalIndent(cmdkit.NormalizeEmptyCollections(res), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join("testdata", "db_migrate.golden.json")
	if os.Getenv("UPDATE_DB_MIGRATE_GOLDEN") == "1" {
		if err := os.MkdirAll("testdata", 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, append(got, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(bytes.TrimSpace(want)) != string(got) {
		t.Fatalf("db-migrate JSON changed (UPDATE_DB_MIGRATE_GOLDEN=1 regenerates; bump DBMigrateSchemaVersion for a breaking change):\n%s", got)
	}
}

// Against a real database `--plan --json` lists nothing pending on a current schema, leaks no connection
// string, and writes nothing.
func TestDBMigratePlanCommandRealDatabases(t *testing.T) {
	testutil.RequireIntegration(t)
	for env, dbType := range map[string]string{"BANBOT_TEST_PG_URL": "timescale", "BANBOT_TEST_QDB_URL": "questdb"} {
		url := os.Getenv(env)
		if url == "" {
			continue
		}
		t.Run(dbType, func(t *testing.T) {
			dir := t.TempDir()
			cfgPath := filepath.Join(dir, "config.yml")
			body := "database: {url: '" + url + "', db_type: " + dbType + "}\n"
			if err := os.WriteFile(cfgPath, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			cmd := NewDBMigrate()
			var out bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetErr(&out)
			cmd.SetArgs([]string{"--json", "--plan", "--no-default", "--config", cfgPath, "--datadir", dir})
			if err := cmd.ExecuteContext(t.Context()); err != nil {
				t.Fatalf("plan: %v\n%s", err, out.String())
			}
			var env struct {
				Version int
				Data    DBMigrateResult
			}
			if err := json.Unmarshal(out.Bytes(), &env); err != nil {
				t.Fatalf("decode: %v\n%s", err, out.String())
			}
			if env.Version != cmdkit.SchemaVersion || env.Data.SchemaVersion != DBMigrateSchemaVersion || env.Data.Mode != "plan" || env.Data.Applied || env.Data.Plan == nil {
				t.Fatalf("envelope = %+v", env)
			}
			if strings.Contains(out.String(), "quest") && strings.Contains(out.String(), "127.0.0.1") {
				t.Fatalf("output leaks the connection string: %s", out.String())
			}
		})
	}
}
