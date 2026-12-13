package series

import (
	"reflect"
	"strings"
	"testing"
)

func TestListSRangeSidsQueryUsesPostgresSchema(t *testing.T) {
	sqlText, args := ArchiveDialect(false).SRangeSidsSQL([]string{"kline", "mark"})
	for _, unexpected := range []string{"sranges_q", "LATEST BY", "is_deleted"} {
		if strings.Contains(sqlText, unexpected) {
			t.Fatalf("PostgreSQL query contains QuestDB syntax %q: %s", unexpected, sqlText)
		}
	}
	if !strings.Contains(sqlText, "FROM sranges") {
		t.Fatalf("PostgreSQL query does not use sranges: %s", sqlText)
	}
	wantArgs := []any{"bar_.*", "mark_.*"}
	if !reflect.DeepEqual(args, wantArgs) {
		t.Fatalf("unexpected query args: got %#v want %#v", args, wantArgs)
	}
}

func TestListSRangeSidsQueryKeepsQuestDBLatestRows(t *testing.T) {
	sqlText, args := ArchiveDialect(true).SRangeSidsSQL([]string{"kline"})
	for _, want := range []string{"FROM sranges_q", "LATEST BY sid, tbl, timeframe, start_ms", "coalesce(is_deleted, false) = false", "tbl ~ $1"} {
		if !strings.Contains(sqlText, want) {
			t.Fatalf("QuestDB query is missing %q: %s", want, sqlText)
		}
	}
	if !reflect.DeepEqual(args, []any{"bar_.*"}) {
		t.Fatalf("unexpected query args: %#v", args)
	}
}

func TestListSRangesBySidQueryUsesPostgresSchema(t *testing.T) {
	sqlText := ArchiveDialect(false).SRangesBySidSQL()
	for _, unexpected := range []string{"sranges_q", "LATEST BY", "is_deleted"} {
		if strings.Contains(sqlText, unexpected) {
			t.Fatalf("PostgreSQL query contains QuestDB syntax %q: %s", unexpected, sqlText)
		}
	}
	if !strings.Contains(sqlText, "FROM sranges") || !strings.Contains(sqlText, "WHERE sid = $1") {
		t.Fatalf("PostgreSQL query does not use the relational range table: %s", sqlText)
	}
}

func TestListSRangesBySidQueryKeepsQuestDBLatestRows(t *testing.T) {
	sqlText := ArchiveDialect(true).SRangesBySidSQL()
	for _, want := range []string{"FROM sranges_q", "LATEST BY sid, tbl, timeframe, start_ms", "coalesce(is_deleted, false) = false"} {
		if !strings.Contains(sqlText, want) {
			t.Fatalf("QuestDB query is missing %q: %s", want, sqlText)
		}
	}
}
