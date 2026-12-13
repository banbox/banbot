package series

import (
	"context"
	"errors"
	"testing"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestTryRepairQuestDBMissingPartitionExecutesRepair(t *testing.T) {
	db := &ormtest.RepairDBStub{}
	err := errors.New("pq: ERROR: Partition '2026-04-15' does not exist in table 'ins_kline_q' directory. Run [ALTER TABLE ins_kline_q FORCE DROP PARTITION LIST '2026-04-15'] to repair the table")
	repaired, repairErr := On(storagetest.TestQueries(t, db, true)).SeriesBackend().RepairMissingPartition(context.Background(), storagetest.TestQueries(t, db, true), err, "unit-test")
	if repairErr != nil {
		t.Fatalf("unexpected repair error: %v", repairErr)
	}
	if !repaired {
		t.Fatal("expected repair to run")
	}
	if len(db.ExecSQL) != 1 {
		t.Fatalf("expected one repair statement, got %d", len(db.ExecSQL))
	}
	if db.ExecSQL[0] != "ALTER TABLE ins_kline_q FORCE DROP PARTITION LIST '2026-04-15'" {
		t.Fatalf("repair sql mismatch: %s", db.ExecSQL[0])
	}
}

func TestTryRepairQuestDBMissingPartitionIgnoresOtherErrors(t *testing.T) {
	db := &ormtest.RepairDBStub{}
	repaired, repairErr := On(storagetest.TestQueries(t, db, true)).SeriesBackend().RepairMissingPartition(context.Background(), storagetest.TestQueries(t, db, true), errors.New("random questdb error"), "unit-test")
	if repairErr != nil {
		t.Fatalf("unexpected repair error: %v", repairErr)
	}
	if repaired {
		t.Fatal("unexpected repair for unrelated error")
	}
	if len(db.ExecSQL) != 0 {
		t.Fatalf("unexpected repair sql: %v", db.ExecSQL)
	}
}
