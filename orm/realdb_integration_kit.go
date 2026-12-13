package orm

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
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
