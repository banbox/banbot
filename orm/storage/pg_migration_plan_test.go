package storage

import (
	"strings"
	"testing"
)

func TestParsePgMigrationsOrderAndSkips(t *testing.T) {
	ddl := "-- header comment\n-- version 1\nCREATE TABLE a(x int);\n-- version 2\nCREATE TABLE b(x int);\n-- version <N>\nignored;\n-- version 3\n"
	got := parsePgMigrations(ddl)
	if len(got) != 2 || got[0].version != 1 || got[1].version != 2 {
		t.Fatalf("parsed = %+v, want versions [1 2] (template marker and body-less section skipped)", got)
	}
	if !strings.Contains(got[0].sql, "CREATE TABLE a") || strings.Contains(got[0].sql, "CREATE TABLE b") {
		t.Fatalf("section 1 sql = %q", got[0].sql)
	}
}

func TestParsePgMigrationsKeepsBadMarkerInPlace(t *testing.T) {
	ddl := "-- version 1\nSELECT 1;\n-- version x1\nSELECT 2;\n-- version 3\nSELECT 3;\n"
	got := parsePgMigrations(ddl)
	if len(got) != 3 {
		t.Fatalf("parsed %d sections, want 3: %+v", len(got), got)
	}
	if got[0].err != nil || got[2].err != nil {
		t.Fatalf("good sections carry errors: %+v", got)
	}
	if got[1].err == nil || !strings.Contains(got[1].err.Error(), `invalid pg migration version marker "x1"`) {
		t.Fatalf("bad marker error = %v", got[1].err)
	}
}

func TestParsePgMigrationsEmbeddedScript(t *testing.T) {
	prev := int64(0)
	for _, m := range parsePgMigrations(DdlPgMigrations) {
		if m.err != nil {
			t.Fatalf("embedded migration script has a bad marker: %v", m.err)
		}
		if m.version <= prev {
			t.Fatalf("migration versions are not increasing: %d after %d", m.version, prev)
		}
		prev = m.version
	}
	if prev == 0 {
		t.Fatal("embedded migration script parsed to nothing")
	}
}
