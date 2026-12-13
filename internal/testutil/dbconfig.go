package testutil

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// HermeticDBConfig describes the database an integration test runs on without reading the developer's own
// $BanDataDir/config.yml (which may be an older, no longer loadable schema and points at a real database).
// The database comes from BANBOT_TEST_PG_URL (TimescaleDB, default) or BANBOT_TEST_QDB_URL (QuestDB); with
// BANBOT_TEST_ORM_BACKEND=questdb the QuestDB server is preferred. dir is a shared data dir under the temp
// dir and text the inline yaml (one binance linear market) to load with config.LoadOptions{NoDefault, DataDir: dir,
// ConfigData: text}. ok is false when no database URL is set: the caller then keeps using the data dir config.
func HermeticDBConfig() (dir, text string, ok bool) {
	pg, qdb := os.Getenv("BANBOT_TEST_PG_URL"), os.Getenv("BANBOT_TEST_QDB_URL")
	url, dbType := pg, "timescale"
	if pg == "" || (strings.EqualFold(os.Getenv("BANBOT_TEST_ORM_BACKEND"), "questdb") && qdb != "") {
		url, dbType = qdb, "questdb"
	}
	if url == "" {
		return "", "", false
	}
	dir = filepath.Join(os.TempDir(), "banbot-realdb-orm-"+dbType)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", "", false
	}
	text = "name: ormtest\nenv: dry_run\nmarkets:\n  crypto: {venue: binance, type: linear, quote: USDT}\n" +
		"time_start: \"2024-01-01\"\ntime_end: \"2024-01-02\"\n" +
		"database:\n  url: " + strconv.Quote(url) + "\n  db_type: " + dbType + "\n  auto_create: true\n  migrate: true\n  max_pool_size: 30\n"
	return dir, text, true
}
