package refdata

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
)

func TestTableSpecDDLMatchesTheHandWrittenMembershipDDL(t *testing.T) {
	quest, pg := &storage.QuestBackend{}, &storage.PgBackend{}
	if got := quest.DDL(membershipSpec); len(got) != 1 || got[0] != ormtest.GoldenMembershipQuest {
		t.Fatalf("membership quest DDL:\n%q", got)
	}
	if got := quest.DDL(membershipSyncSpec); len(got) != 1 || got[0] != ormtest.GoldenMembershipSyncQuest {
		t.Fatalf("membership_sync quest DDL:\n%q", got)
	}
	got := pg.DDL(membershipSpec)
	if len(got) != 2 || got[0] != ormtest.GoldenMembershipPg || got[1] != ormtest.GoldenMembershipPgIndex {
		t.Fatalf("membership pg DDL:\n%q", got)
	}
	if got := pg.DDL(membershipSyncSpec); len(got) != 1 || got[0] != ormtest.GoldenMembershipSyncPg {
		t.Fatalf("membership_sync pg DDL:\n%q", got)
	}
}

func TestSelectCurrentPerBackend(t *testing.T) {
	spec := adjust.CorpActionTable.Spec()
	f := storage.CurrentFilter{
		Keys:  []storage.CondFn{storage.Eq("sid", int32(7))},
		Facts: []storage.CondFn{storage.Cmp("ex_ms", ">=", int64(5))},
	}
	sql, args := (&storage.QuestBackend{}).SelectCurrent(spec, []string{"ex_ms", "is_deleted"}, f, " ORDER BY ex_ms")
	want := "SELECT ex_ms, is_deleted FROM (SELECT * FROM corp_action_q LATEST BY sid, ex_ms, type WHERE sid = $1) " +
		"WHERE coalesce(is_deleted, false) = false AND ex_ms >= $2 ORDER BY ex_ms"
	if sql != want || len(args) != 2 {
		t.Fatalf("quest select:\n%s\n%v", sql, args)
	}
	f.Tombstones = true
	sql, _ = (&storage.QuestBackend{}).SelectCurrent(spec, []string{"ex_ms"}, f, "")
	if strings.Contains(sql, "coalesce") {
		t.Fatalf("tombstones requested but filtered: %s", sql)
	}
	f.Tombstones = false
	sql, args = (&storage.PgBackend{}).SelectCurrent(spec, []string{"ex_ms"}, f, "")
	if sql != "SELECT ex_ms FROM corp_action WHERE sid = $1 AND ex_ms >= $2 AND is_deleted = false" || len(args) != 2 {
		t.Fatalf("pg select: %s", sql)
	}
	sql, _ = (&storage.PgBackend{}).SelectCurrent(membershipSpec, []string{"sid"}, storage.CurrentFilter{Keys: []storage.CondFn{storage.InInts("sid", []int32{1, 2})}}, "")
	if sql != "SELECT sid FROM membership WHERE sid IN (1,2)" {
		t.Fatalf("hard-delete table has no tombstone filter: %s", sql)
	}
}

func TestPgUpsertAndDeleteSQL(t *testing.T) {
	b := &storage.PgBackend{}
	if got := b.UpsertSQL(membershipSpec); got != "INSERT INTO membership (grp, sid, start_ms, end_ms, weight)\nVALUES ($1, $2, $3, $4, $5)\n"+
		"ON CONFLICT (grp, sid, start_ms) DO UPDATE SET end_ms = EXCLUDED.end_ms, weight = EXCLUDED.weight" {
		t.Fatalf("upsert: %s", got)
	}
	if got := b.DeleteSQL(membershipSpec); got != "DELETE FROM membership WHERE grp = $1 AND sid = $2 AND start_ms = $3" {
		t.Fatalf("delete: %s", got)
	}
	if got := b.UpsertSQL(adjust.CorpActionTable.Spec()); !strings.Contains(got, "is_deleted = EXCLUDED.is_deleted") {
		t.Fatalf("soft delete upsert: %s", got)
	}
}
