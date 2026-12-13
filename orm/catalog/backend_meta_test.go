package catalog

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5"
)

// A QuestDB rule version that never becomes visible is a read error that keeps the written row; PG has nothing
// to wait for and does not touch the database.
func TestAwaitRuleVersionsTimeoutAndPg(t *testing.T) {
	ins := []*orm.Instrument{{ID: 7, Ver: 1_700_000_000_000_000}}
	probes := 0
	quest := storagetest.TestQueries(t, &ormtest.VisibilityDBStub{QueryRowX: func(sql string, _ ...any) pgx.Row {
		probes++
		if !strings.Contains(sql, "FROM instrument_q WHERE sid = $1 AND ts = $2") {
			t.Errorf("unexpected probe: %s", sql)
		}
		return ormtest.VisibilityRowStub{ScanX: func(dest ...any) error {
			*dest[0].(**time.Time) = nil // not applied yet
			return nil
		}}
	}}, true, storagetest.WithInstantVisibility())
	err := On(quest).catalogBackend().AwaitRuleVersions(context.Background(), quest, ins)
	if err == nil || !strings.Contains(err.Error(), "rule version not visible before timeout: table=instrument_q sid=7") || probes == 0 {
		t.Fatalf("quest timeout = %v after %d probes", err, probes)
	}
	pg := storagetest.TestQueries(t, &ormtest.VisibilityDBStub{}, false)
	if err := On(pg).catalogBackend().AwaitRuleVersions(context.Background(), pg, ins); err != nil {
		t.Fatal(err)
	}
}
