package series

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestDelInsKlineQuestDBUsesCurrentSchema(t *testing.T) {
	db := &ormtest.RepairDBStub{}
	q := storagetest.TestQueries(t, db, true)
	err := On(q).DelInsKline(context.Background(), 1, "1m", time.Unix(0, 0).UTC())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(db.ExecSQL) != 1 {
		t.Fatalf("expected one insert statement, got %d", len(db.ExecSQL))
	}
	sql := db.ExecSQL[0]
	if !strings.Contains(sql, "INSERT INTO ins_kline_q") {
		t.Fatalf("unexpected SQL: %s", sql)
	}
	if strings.Contains(sql, "deleted_at") {
		t.Fatalf("unexpected deleted_at reference in SQL: %s", sql)
	}
}
