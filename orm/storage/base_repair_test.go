package storage

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormtest"
)

func TestParseQuestDBMissingPartitionRepair(t *testing.T) {
	err := errors.New("pq: ERROR: Partition `2026-04-15` does not exist in table 'ins_kline_q' directory. Run [ALTER TABLE ins_kline_q FORCE DROP PARTITION LIST '2026-04-15'] to repair the table or the database from the backup.; where='from'")
	repair := ParseQuestDBMissingPartitionRepair(err)
	if repair == nil {
		t.Fatal("expected repair suggestion")
	}
	if repair.Table != "ins_kline_q" {
		t.Fatalf("table mismatch: %s", repair.Table)
	}
	if repair.Partition != "2026-04-15" {
		t.Fatalf("partition mismatch: %s", repair.Partition)
	}
	if repair.SQL() != "ALTER TABLE ins_kline_q FORCE DROP PARTITION LIST '2026-04-15'" {
		t.Fatalf("sql mismatch: %s", repair.SQL())
	}
}

func TestNewDbErrClassifiesBrokenPipeAsConnectionFailure(t *testing.T) {
	err := NewDbErr(core.ErrDbReadFail, errors.New("write tcp 127.0.0.1:1234->127.0.0.1:8812: write: broken pipe"))
	if err.Code != core.ErrDbConnFail {
		t.Fatalf("expected connection failure code, got %d (%s)", err.Code, err.Short())
	}
}

func TestParseQuestDBMissingPartitionRepairRejectsMismatch(t *testing.T) {
	err := errors.New("pq: ERROR: Partition '2026-04-15' does not exist in table 'ins_kline_q' directory. Run [ALTER TABLE sranges_q FORCE DROP PARTITION LIST '2026-04-15'] to repair the table")
	if repair := ParseQuestDBMissingPartitionRepair(err); repair != nil {
		t.Fatalf("unexpected repair parsed: %+v", repair)
	}
}

func TestEnsureQuestDBCreateTablesExecutesOnlyCreateStatements(t *testing.T) {
	db := &ormtest.RepairDBStub{}

	err := EnsureQuestDBCreateTables(context.Background(), db, DdlQdbMigrations)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(db.ExecSQL) == 0 {
		t.Fatal("expected create statements to run")
	}

	for _, sql := range db.ExecSQL {
		lower := strings.ToLower(strings.TrimSpace(sql))
		if !strings.HasPrefix(lower, "create table if not exists ") {
			t.Fatalf("unexpected non-create statement executed: %s", sql)
		}
	}

	wantTables := []string{"exsymbol_q", "calendar_day_q", "calendar_cov_q", "adj_factors_q", "sranges_q", "ins_kline_q", "kline_un_q"}
	for _, name := range wantTables {
		found := false
		for _, sql := range db.ExecSQL {
			if strings.Contains(strings.ToLower(sql), "create table if not exists "+name) {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected create statement for %s", name)
		}
	}
}
