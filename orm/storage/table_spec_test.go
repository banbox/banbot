package storage

import (
	"testing"
)

func TestDialectFragments(t *testing.T) {
	quest, pg := &QuestBackend{}, &PgBackend{}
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

func TestBackendIsBoundOncePerStorage(t *testing.T) {
	pgS, qS := newTestStorage(t, false), newTestStorage(t, true)
	if pgS.Backend().Kind() != BackendPg || qS.Backend().Kind() != BackendQuest {
		t.Fatal("storage backend kind")
	}
	if pgS.Backend() != pgS.Backend() {
		t.Fatal("backend must be resolved once")
	}
}
