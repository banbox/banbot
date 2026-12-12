package orm

import (
	"strings"
	"testing"
	"time"
)

func TestMetaOpsDialectFragments(t *testing.T) {
	quest, pg := &questBackend{}, &pgBackend{}
	if got, ok := quest.TimeArg(1500).(time.Time); !ok || got.UnixMilli() != 1500 {
		t.Fatalf("quest time arg: %v", quest.TimeArg(1500))
	}
	if got, ok := pg.TimeArg(1500).(int64); !ok || got != 1500 {
		t.Fatalf("pg time arg: %v", pg.TimeArg(1500))
	}
	for _, b := range []MetaOps{quest, pg} {
		dest, ms := b.TimeScan()
		switch d := dest.(type) {
		case *time.Time:
			*d = time.UnixMilli(42)
		case *int64:
			*d = 42
		default:
			t.Fatalf("scan destination %T", dest)
		}
		if ms() != 42 {
			t.Fatalf("scanned ms = %d", ms())
		}
	}
	if got := pg.JSONFloat("extra", "roe"); got != "(extra->>'roe')::float8" {
		t.Fatal(got)
	}
	if got := quest.JSONFloat("extra", "roe"); got != "json_extract(extra, '$.roe')::double" {
		t.Fatal(got)
	}
	if pg.JSONParam(3) != "$3::jsonb" || quest.JSONParam(3) != "$3" || pg.JSONSelect("extra") != "extra::text" || quest.JSONSelect("extra") != "extra" {
		t.Fatal("json fragments")
	}
	if pg.InsertIgnoreTail("a, b") != " ON CONFLICT (a, b) DO NOTHING" || quest.InsertIgnoreTail("a, b") != "" {
		t.Fatal("insert ignore tail")
	}
	sql, args := pg.FinAsOfSQL("c", "fin_income", "period IN ('quarter')", []any{1, 2}, true, []int32{5, 6}, true)
	if !strings.Contains(sql, "f.ts >= $2") || !strings.Contains(sql, "unnest($3::int4[])") || len(args) != 3 {
		t.Fatalf("pg as-of: %s %v", sql, args)
	}
	sql, args = quest.FinAsOfSQL("c", "fin_income", "period IN ('quarter')", []any{1}, false, []int32{5, 6}, true)
	if !strings.HasSuffix(sql, "AND sid IN (5,6) LATEST ON ts PARTITION BY sid, period_end, period") || len(args) != 1 {
		t.Fatalf("quest as-of: %s %v", sql, args)
	}
	sql, _ = quest.FinAsOfSQL("c", "t", "p", nil, false, []int32{5}, false)
	if strings.Contains(sql, "sid IN") {
		t.Fatalf("large sid lists are not inlined: %s", sql)
	}
}

func TestVersionedFingerprintSQL(t *testing.T) {
	if got := (&questBackend{}).FingerprintSQL(adjFactorSpec); got != "SELECT count(), cast(max(ts) as long) FROM adj_factors_q" {
		t.Fatal(got)
	}
	if got := (&pgBackend{}).FingerprintSQL(adjFactorSpec); got != "SELECT count(*)::bigint, sum(hashtext(sid::text || ':' || sub_id::text || ':' || start_ms::text || ':' || factor::text || ':' || share::text)::bigint)::bigint FROM adj_factors" {
		t.Fatal(got)
	}
}
