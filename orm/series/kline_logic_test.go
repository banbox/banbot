package series

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestRefreshAggPgReturnsRepairedWindow(t *testing.T) {
	const (
		base = int64(1_700_000_100_000)
		sid  = int32(-101)
	)
	// The query handle has no bound exchange adapter, so the alignment offset is 0.
	db := &ormtest.VisibilityDBStub{ExecX: func(sql string, _ ...interface{}) (pgconn.CommandTag, error) {
		if !strings.Contains(sql, `DELETE FROM "bar_crypto_5m" target`) || !strings.Contains(sql, `INSERT INTO "bar_crypto_5m"`) ||
			!strings.Contains(sql, "SELECT $1::integer AS sid") ||
			!strings.Contains(sql, "HAVING COUNT(*) = 5 OR ($4::bigint >") ||
			!strings.Contains(sql, "ON CONFLICT (sid, time) DO UPDATE") {
			t.Fatalf("unexpected aggregation SQL: %s", sql)
		}
		return pgconn.NewCommandTag("INSERT 0 2"), nil
	}}
	start, end, err := On(storagetest.TestQueries(t, db, false)).refreshAggPg(context.Background(), orm.BarFamilyByName(orm.BarFamilyCrypto), orm.NewKlineAgg("5m", "1m", "", "", "", "", ""), sid, base, base+900_000, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if start != base || end != base+900_000 {
		t.Fatalf("repair window = %d/%d, want %d/%d", start, end, base, base+900_000)
	}
}

func TestAllowPartialTerminalAggregate(t *testing.T) {
	const day = int64(86_400_000)
	const start = int64(1_700_000_000_000)
	if allowPartialTerminalAggregate(0, start, day) {
		t.Fatal("active market must not produce a partial aggregate")
	}
	if allowPartialTerminalAggregate(start, start, day) {
		t.Fatal("a delisting at candle open must not produce a partial aggregate")
	}
	if allowPartialTerminalAggregate(start+day, start, day) {
		t.Fatal("a complete candle ending at delisting must use normal aggregation")
	}
	if !allowPartialTerminalAggregate(start+day/2, start, day) {
		t.Fatal("a delisting inside the candle must preserve real terminal bars")
	}
}

func TestAggregateEndForTerminalDelist(t *testing.T) {
	const day = int64(86_400_000)
	const start = int64(1_700_000_000_000)
	if got := aggregateEndForTerminalDelist(start+day/2, start, start+day/2, day); got != start+day {
		t.Fatalf("terminal delisting aggregate end=%d, want %d", got, start+day)
	}
	if got := aggregateEndForTerminalDelist(start+day/3, start, start+day/2, day); got != start {
		t.Fatalf("unreached delisting aggregate end=%d, want %d", got, start)
	}
	if got := aggregateEndForTerminalDelist(start+2*day, start+day, 0, day); got != start+day {
		t.Fatalf("active market aggregate end=%d, want %d", got, start+day)
	}
}

func TestExactKlineHolesPreservesInteriorAndTrailingGaps(t *testing.T) {
	got := exactKlineHoles([]int64{100, 200, 400}, 100, 100, 600)
	want := []orm.MSRange{{Start: 300, Stop: 400}, {Start: 500, Stop: 600}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("holes = %+v, want %+v", got, want)
	}
	got = exactKlineHoles(nil, 100, 100, 600)
	want = []orm.MSRange{{Start: 100, Stop: 600}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("empty physical window holes = %+v, want %+v", got, want)
	}
}

func TestGetDownTFMapping(t *testing.T) {
	tests := []struct {
		in   string
		want string
	}{
		{in: "1m", want: "1m"},
		{in: "5m", want: "1m"},
		{in: "15m", want: "15m"},
		{in: "45m", want: "15m"},
		{in: "1h", want: "1h"},
		{in: "2h", want: "1h"},
		{in: "1d", want: "1d"},
		{in: "3d", want: "1d"},
		{in: "17m", want: "1m"},
		{in: "20m", want: "1m"},
		{in: "90m", want: "15m"},
		{in: "25h", want: "1h"},
		{in: "32h", want: "1h"},
	}
	for _, tt := range tests {
		got, err := GetDownTF(tt.in)
		if err != nil {
			t.Fatalf("GetDownTF(%s) unexpected err: %v", tt.in, err)
		}
		if got != tt.want {
			t.Fatalf("GetDownTF(%s) want=%s got=%s", tt.in, tt.want, got)
		}
	}
}

func TestGetDownTFInvalid(t *testing.T) {
	for _, tf := range []string{"30s", "59s", "90s", "bad"} {
		if _, err := GetDownTF(tf); err == nil {
			t.Fatalf("GetDownTF(%s) should fail", tf)
		}
	}
}

func TestUnfinishChain(t *testing.T) {
	if got := unfinishChain("1m"); len(got) != 0 {
		t.Fatalf("1m chain should be empty, got=%v", got)
	}
	got5m := unfinishChain("5m")
	if len(got5m) != 1 || got5m[0] != "1m" {
		t.Fatalf("5m chain mismatch, got=%v", got5m)
	}
	got1h := unfinishChain("1h")
	want1h := []string{"15m", "5m", "1m"}
	if len(got1h) != len(want1h) {
		t.Fatalf("1h chain len mismatch, got=%v", got1h)
	}
	for i := range want1h {
		if got1h[i] != want1h[i] {
			t.Fatalf("1h chain mismatch, want=%v got=%v", want1h, got1h)
		}
	}
}
