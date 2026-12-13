package orm

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/orm/qdbx"
)

func TestBuildQuestRewriteSQLUsesTableColumnSchemaProperties(t *testing.T) {
	columns := []qdbx.Column{
		{Name: "instrument", Type: "SYMBOL", UpsertKey: true},
		{Name: "event_time", Type: "TIMESTAMP", Designated: true, UpsertKey: true},
		{Name: "metric", Type: "DOUBLE"},
		{Name: "optional_note", Type: "STRING"},
	}

	got, err := qdbx.BuildRewriteSQL("series_compact", "series", "instrument = 'BTC'", "month", "event_time", columns)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`SELECT "instrument", "event_time", "metric", "optional_note"`,
		`FROM "series"`,
		`TIMESTAMP("event_time") PARTITION BY MONTH WAL`,
		`DEDUP UPSERT KEYS("instrument", "event_time")`,
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("rewrite SQL %q missing %q", got, want)
		}
	}
	if strings.Contains(got, `DEDUP UPSERT KEYS("sid", "ts")`) || strings.Contains(got, `TIMESTAMP("ts")`) {
		t.Fatalf("rewrite SQL hard-coded schema properties: %q", got)
	}
}
