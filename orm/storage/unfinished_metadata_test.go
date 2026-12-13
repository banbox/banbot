package storage

import (
	"strings"
	"testing"
)

func TestQuestUnfinishedMigrationAddsNullableTimestampWithoutRebuilding(t *testing.T) {
	if !strings.Contains(DdlQdbMigrations, "ALTER TABLE kline_un_q ADD COLUMN bar_ts TIMESTAMP") {
		t.Fatal("missing additive unfinished-event timestamp migration")
	}
	if strings.Contains(DdlQdbMigrations, "DROP TABLE kline_un_q") {
		t.Fatal("unfinished migration destroys old rows")
	}
}
