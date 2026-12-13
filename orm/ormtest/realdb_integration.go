package ormtest

import (
	"fmt"

	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/testutil"
)

const (
	RealDBQuestEnv = "BANBOT_TEST_QDB_URL"
	RealDBPgEnv    = "BANBOT_TEST_PG_URL"
)

// realDBDataDir is the data directory of the test storages: the storage identity, the QuestDB sid lease and the
// metadata version highwater derive from it, so every test process sharing a TMPDIR coordinates through it.
func RealDBDataDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(os.TempDir(), "banbot-realdb")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		dir = resolved
	}
	return dir
}

func RealDBRunID() string {
	return strconv.FormatInt(time.Now().UnixNano(), 36)
}

// realDBLatestVersion is the highest numeric version marker of a migration file.
func RealDBLatestVersion(ddl string) int64 {
	var latest int64
	for _, section := range strings.Split(ddl, "-- version") {
		head, _, _ := strings.Cut(strings.TrimSpace(section), "\n")
		if v, err := strconv.ParseInt(strings.TrimSpace(head), 10, 64); err == nil && v > latest {
			latest = v
		}
	}
	return latest
}

// RealDBConfig is the database configuration of a real-database test against the server named by env: it skips
// unless integration tests are enabled and the server URL is set. The storage packages open it through the
// production path.
func RealDBConfig(t *testing.T, env, dbType string) (cfg *config.DatabaseConfig, dataDir string) {
	t.Helper()
	testutil.RequireIntegration(t)
	url := os.Getenv(env)
	if url == "" {
		t.Skipf("set %s to run this test against a real %s", env, dbType)
	}
	return &config.DatabaseConfig{Url: url, DbType: dbType, AutoCreate: true, Migrate: true, MaxPoolSize: 30}, RealDBDataDir(t)
}

// StorageIdentity is the identity of a unit-test storage: unique per test and call, so lease roots, locks and
// caches never leak between tests.
func StorageIdentity(t testing.TB) string {
	return fmt.Sprintf("test:%s:%d", t.Name(), time.Now().UnixNano())
}
