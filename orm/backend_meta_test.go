package orm

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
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

// A QuestDB rule version that never becomes visible is a read error that keeps the written row; PG has nothing
// to wait for and does not touch the database.
func TestAwaitRuleVersionsTimeoutAndPg(t *testing.T) {
	ins := []*Instrument{{ID: 7, Ver: 1_700_000_000_000_000}}
	probes := 0
	quest := testQueries(t, &visibilityDBStub{queryRow: func(sql string, _ ...any) pgx.Row {
		probes++
		if !strings.Contains(sql, "FROM instrument_q WHERE sid = $1 AND ts = $2") {
			t.Errorf("unexpected probe: %s", sql)
		}
		return visibilityRowStub{scan: func(dest ...any) error {
			*dest[0].(**time.Time) = nil // not applied yet
			return nil
		}}
	}}, true, withInstantVisibility())
	err := quest.catalogBackend().AwaitRuleVersions(context.Background(), quest, ins)
	if err == nil || !strings.Contains(err.Error(), "rule version not visible before timeout: table=instrument_q sid=7") || probes == 0 {
		t.Fatalf("quest timeout = %v after %d probes", err, probes)
	}
	pg := testQueries(t, &visibilityDBStub{}, false)
	if err := pg.catalogBackend().AwaitRuleVersions(context.Background(), pg, ins); err != nil {
		t.Fatal(err)
	}
}
