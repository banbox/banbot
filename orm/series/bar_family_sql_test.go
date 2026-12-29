package series

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
)

// The in-database aggregation of every family aggregates each column by its declared rule.
func TestBuildRefreshAggPgSQLPerFamily(t *testing.T) {
	for _, fam := range orm.BarFamilies() {
		sql, err := buildRefreshAggPgSQL(fam, "1m", "5m", 300_000)
		if err != nil {
			t.Fatalf("%s: %v", fam.Name, err)
		}
		for _, want := range []string{
			`FROM "` + fam.Table("1m") + `"`, `DELETE FROM "` + fam.Table("5m") + `" target`,
			`INSERT INTO "` + fam.Table("5m") + `" (sid, time, ` + strings.Join(QuoteSeriesFields(fam.FieldNames()), ", ") + `)`,
			// prices come from the source bars that traded, all of them when none did
			`COALESCE((array_agg("open" ORDER BY time) FILTER (WHERE "volume" > 0))[1], (array_agg("open" ORDER BY time))[1]) AS "open"`,
			`COALESCE(MAX("high") FILTER (WHERE "volume" > 0), MAX("high")) AS "high"`,
			`COALESCE(MIN("low") FILTER (WHERE "volume" > 0), MIN("low")) AS "low"`,
			`COALESCE((array_agg("close" ORDER BY time DESC) FILTER (WHERE "volume" > 0))[1], (array_agg("close" ORDER BY time DESC))[1]) AS "close"`,
			`SUM("volume") AS "volume"`,
		} {
			if !strings.Contains(sql, want) {
				t.Fatalf("%s: aggregation SQL lacks %q:\n%s", fam.Name, want, sql)
			}
		}
		for i := range fam.Fields {
			field := &fam.Fields[i]
			if i < len(orm.OhlcvBarFields) {
				continue
			}
			col := `"` + field.Name + `"`
			var want string
			switch field.Agg {
			case "sum":
				want = "SUM(" + col + ") AS " + col
			case "first":
				want = "(array_agg(" + col + " ORDER BY time) FILTER (WHERE " + col + " IS NOT NULL))[1] AS " + col
			case "last":
				want = "(array_agg(" + col + " ORDER BY time DESC) FILTER (WHERE " + col + " IS NOT NULL))[1] AS " + col
			default:
				t.Fatalf("%s.%s: rule %q has no expectation", fam.Name, field.Name, field.Agg)
			}
			if !strings.Contains(sql, want) || !strings.Contains(sql, col+" = EXCLUDED."+col) {
				t.Fatalf("%s: column %s is not aggregated as %q:\n%s", fam.Name, field.Name, want, sql)
			}
		}
	}
}
