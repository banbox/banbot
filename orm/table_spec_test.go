package orm

import (
	"regexp"
	"strings"
	"testing"
)

// The membership DDL is pinned byte for byte to the hand-written statements the spec replaced.
const (
	goldenMembershipQuest = `CREATE TABLE IF NOT EXISTS membership_q (
  ts         TIMESTAMP,
  grp        SYMBOL CAPACITY 4096,
  sid        INT,
  start_ms   LONG,
  end_ms     LONG,
  weight     DOUBLE,
  is_deleted BOOLEAN
) TIMESTAMP(ts) PARTITION BY YEAR WAL
DEDUP UPSERT KEYS(grp, sid, start_ms, ts)`
	goldenMembershipSyncQuest = `CREATE TABLE IF NOT EXISTS membership_sync_q (
  ts          TIMESTAMP,
  grp         SYMBOL CAPACITY 4096,
  source      SYMBOL,
  through_ms  LONG,
  snapshot_ms LONG,
  updated_ms  LONG,
  is_deleted  BOOLEAN
) TIMESTAMP(ts) PARTITION BY YEAR WAL
DEDUP UPSERT KEYS(grp, source, ts)`
	goldenMembershipPg = `CREATE TABLE IF NOT EXISTS public.membership (
    grp      text   NOT NULL,
    sid      int4   NOT NULL,
    start_ms int8   NOT NULL,
    end_ms   int8   NOT NULL DEFAULT 0,
    weight   float8 NOT NULL DEFAULT 0,
    PRIMARY KEY (grp, sid, start_ms)
)`
	goldenMembershipPgIndex = `CREATE INDEX IF NOT EXISTS membership_sid_idx ON public.membership (sid)`
	goldenMembershipSyncPg  = `CREATE TABLE IF NOT EXISTS public.membership_sync (
    grp         text NOT NULL,
    source      text NOT NULL,
    through_ms  int8 NOT NULL DEFAULT 0,
    snapshot_ms int8 NOT NULL DEFAULT 0,
    updated_ms  int8 NOT NULL DEFAULT 0,
    PRIMARY KEY (grp, source)
)`
)

func TestTableSpecDDLMatchesTheHandWrittenMembershipDDL(t *testing.T) {
	quest, pg := &questBackend{}, &pgBackend{}
	if got := quest.DDL(membershipSpec); len(got) != 1 || got[0] != goldenMembershipQuest {
		t.Fatalf("membership quest DDL:\n%q", got)
	}
	if got := quest.DDL(membershipSyncSpec); len(got) != 1 || got[0] != goldenMembershipSyncQuest {
		t.Fatalf("membership_sync quest DDL:\n%q", got)
	}
	got := pg.DDL(membershipSpec)
	if len(got) != 2 || got[0] != goldenMembershipPg || got[1] != goldenMembershipPgIndex {
		t.Fatalf("membership pg DDL:\n%q", got)
	}
	if got := pg.DDL(membershipSyncSpec); len(got) != 1 || got[0] != goldenMembershipSyncPg {
		t.Fatalf("membership_sync pg DDL:\n%q", got)
	}
}

var ddlSpace = regexp.MustCompile(`\s+`)

// normalizeDDL makes two statements comparable: whitespace, case of keywords and the spacing around parentheses
// and commas do not matter.
func normalizeDDL(s string) string {
	s = ddlSpace.ReplaceAllString(strings.TrimSpace(s), " ")
	s = strings.NewReplacer(" (", "(", "( ", "(", " )", ")", ", ", ",", " ,", ",").Replace(s)
	return strings.ToLower(strings.TrimSuffix(s, ";"))
}

// migrationStatement extracts the CREATE TABLE statement of table from a migration script.
func migrationStatement(t *testing.T, script, table string) string {
	t.Helper()
	re := regexp.MustCompile(`(?s)CREATE TABLE IF NOT EXISTS (?:public\.)?` + regexp.QuoteMeta(table) + `\s*\(.*?;`)
	m := re.FindString(script)
	if m == "" {
		t.Fatalf("migration script has no CREATE TABLE for %s", table)
	}
	return m
}

// The generated DDL of the metadata tables equals the statements of the migration scripts, which stay the
// source of truth for databases that were created before the specs existed.
func TestTableSpecDDLMatchesTheMigrationScripts(t *testing.T) {
	quest, pg := &questBackend{}, &pgBackend{}
	for _, spec := range []*TableSpec{corpActionTable.Spec(), calendarDaySpec, calendarCovSpec, aliasSpec} {
		want := normalizeDDL(migrationStatement(t, ddlQdbMigrations, spec.Quest))
		if got := normalizeDDL(quest.DDL(spec)[0]); got != want {
			t.Errorf("%s quest DDL\n got %s\nwant %s", spec.Quest, got, want)
		}
		want = normalizeDDL(migrationStatement(t, ddlPgMigrations, spec.Pg))
		if got := normalizeDDL(pg.DDL(spec)[0]); got != want {
			t.Errorf("%s pg DDL\n got %s\nwant %s", spec.Pg, got, want)
		}
	}
}

func TestDialectFragments(t *testing.T) {
	quest, pg := &questBackend{}, &pgBackend{}
	if quest.Kind() != BackendQuest || pg.Kind() != BackendPg {
		t.Fatal("backend kinds")
	}
	for _, d := range []Dialect{quest, pg} {
		if d.Param(3) != "$3" || d.BoolLit(true) != "true" || d.BoolLit(false) != "false" || d.Ident("a b") != `"a b"` {
			t.Fatalf("%s common fragments: %s %s %s", d.Kind(), d.Param(3), d.BoolLit(true), d.Ident("a b"))
		}
	}
	if got := quest.LatestPerKey("t", []string{"a", "b"}, "ts", " WHERE a = 1"); got != "SELECT * FROM t LATEST BY a, b WHERE a = 1" {
		t.Fatalf("quest latest: %s", got)
	}
	if got := pg.LatestPerKey("t", []string{"a", "b"}, "ts", " WHERE a = 1"); got != "SELECT DISTINCT ON (a, b) * FROM t WHERE a = 1 ORDER BY a, b, ts DESC" {
		t.Fatalf("pg latest: %s", got)
	}
	col := &ColSpec{Name: "x", Type: ColSymbol, QuestCapacity: 8, PgType: "varchar(4)"}
	if quest.ColumnType(col) != "SYMBOL CAPACITY 8" || pg.ColumnType(col) != "varchar(4)" {
		t.Fatalf("column types: %s %s", quest.ColumnType(col), pg.ColumnType(col))
	}
	for typ, want := range map[ColType][2]string{
		ColInt32: {"INT", "int4"}, ColInt64: {"LONG", "int8"}, ColFloat64: {"DOUBLE", "float8"},
		ColBool: {"BOOLEAN", "boolean"}, ColString: {"STRING", "text"}, ColSymbol: {"SYMBOL", "text"},
	} {
		c := &ColSpec{Type: typ}
		if quest.ColumnType(c) != want[0] || pg.ColumnType(c) != want[1] {
			t.Errorf("type %d: %s %s, want %v", typ, quest.ColumnType(c), pg.ColumnType(c), want)
		}
	}
}

func TestSelectCurrentPerBackend(t *testing.T) {
	spec := corpActionTable.Spec()
	f := CurrentFilter{
		Keys:  []CondFn{Eq("sid", int32(7))},
		Facts: []CondFn{Cmp("ex_ms", ">=", int64(5))},
	}
	sql, args := (&questBackend{}).SelectCurrent(spec, []string{"ex_ms", "is_deleted"}, f, " ORDER BY ex_ms")
	want := "SELECT ex_ms, is_deleted FROM (SELECT * FROM corp_action_q LATEST BY sid, ex_ms, type WHERE sid = $1) " +
		"WHERE coalesce(is_deleted, false) = false AND ex_ms >= $2 ORDER BY ex_ms"
	if sql != want || len(args) != 2 {
		t.Fatalf("quest select:\n%s\n%v", sql, args)
	}
	f.Tombstones = true
	sql, _ = (&questBackend{}).SelectCurrent(spec, []string{"ex_ms"}, f, "")
	if strings.Contains(sql, "coalesce") {
		t.Fatalf("tombstones requested but filtered: %s", sql)
	}
	f.Tombstones = false
	sql, args = (&pgBackend{}).SelectCurrent(spec, []string{"ex_ms"}, f, "")
	if sql != "SELECT ex_ms FROM corp_action WHERE sid = $1 AND ex_ms >= $2 AND is_deleted = false" || len(args) != 2 {
		t.Fatalf("pg select: %s", sql)
	}
	sql, _ = (&pgBackend{}).SelectCurrent(membershipSpec, []string{"sid"}, CurrentFilter{Keys: []CondFn{InInts("sid", []int32{1, 2})}}, "")
	if sql != "SELECT sid FROM membership WHERE sid IN (1,2)" {
		t.Fatalf("hard-delete table has no tombstone filter: %s", sql)
	}
}

func TestQuestInsertSQLWritesBooleansAsLiterals(t *testing.T) {
	b := &questBackend{}
	rows := [][]any{{"cal", int32(1), "[]", true}, {"cal", int32(2), "[1]", false}}
	sql, args := b.insertSQL(calendarDaySpec, rows, []bool{false, true})
	want := "INSERT INTO calendar_day_q (ts,calendar_id,trading_day,sessions,half_day,is_deleted) VALUES " +
		"($1,$2,$3,$4,true,false),($5,$6,$7,$8,false,true)"
	if sql != want {
		t.Fatalf("insert:\n%s", sql)
	}
	if len(args) != 8 || args[1] != "cal" || args[6] != int32(2) {
		t.Fatalf("args %v", args)
	}
}

func TestPgUpsertAndDeleteSQL(t *testing.T) {
	b := &pgBackend{}
	if got := b.upsertSQL(membershipSpec); got != "INSERT INTO membership (grp, sid, start_ms, end_ms, weight)\nVALUES ($1, $2, $3, $4, $5)\n"+
		"ON CONFLICT (grp, sid, start_ms) DO UPDATE SET end_ms = EXCLUDED.end_ms, weight = EXCLUDED.weight" {
		t.Fatalf("upsert: %s", got)
	}
	if got := b.deleteSQL(membershipSpec); got != "DELETE FROM membership WHERE grp = $1 AND sid = $2 AND start_ms = $3" {
		t.Fatalf("delete: %s", got)
	}
	if got := b.upsertSQL(corpActionTable.Spec()); !strings.Contains(got, "is_deleted = EXCLUDED.is_deleted") {
		t.Fatalf("soft delete upsert: %s", got)
	}
}

func TestBackendIsBoundOncePerStorage(t *testing.T) {
	pgS, qS := testStorage(t, false), testStorage(t, true)
	if pgS.Backend().Kind() != BackendPg || qS.Backend().Kind() != BackendQuest {
		t.Fatal("storage backend kind")
	}
	if pgS.Backend() != pgS.Backend() {
		t.Fatal("backend must be resolved once")
	}
}
