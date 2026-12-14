package readmodel_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/banbox/banbot/orm/readmodel/readmodeltest"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestRealDBQuestBarScan(t *testing.T) { realDBBarScan(t, ormtest.RealDBQuestEnv, "questdb") }

func TestRealDBTimescaleBarScan(t *testing.T) { realDBBarScan(t, ormtest.RealDBPgEnv, "timescale") }

// realDBBarScan writes 5m rows straight into the bar table (aligned, misaligned and with holes: what ReadBars
// would not return) and reads them back through ReadCloses and BarStats on both access paths.
func realDBBarScan(t *testing.T, env, dbType string) {
	st, dataDir := storagetest.RealDBOpen(t, env, dbType)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	seed := readmodeltest.Seed(ctx, t, st, dataDir)
	sid := seed.Sids["600519.SH"]
	t0 := time.Date(2026, 2, 2, 0, 0, 0, 0, time.UTC).UnixMilli()
	const min = int64(60_000)
	// aligned at 0 5 10 40 45 minutes, misaligned at 12.5 and 46 minutes
	offsets := []int64{0, 5 * min, 10 * min, 12*min + min/2, 40 * min, 45 * min, 46 * min}
	q, conn, err := st.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Release)
	table := orm.BarTable(orm.BarFamilyStock, "5m")
	for i, off := range offsets {
		var tm any = t0 + off
		sqlText := fmt.Sprintf("INSERT INTO %s (sid, time, open, high, low, close, volume) VALUES ($1, $2, 1, 2, 0.5, $3, 10)", table)
		if st.IsQuestDB() {
			tm = time.UnixMilli(t0 + off).UTC()
			sqlText = fmt.Sprintf("INSERT INTO %s (sid, ts, open, high, low, close, volume) VALUES ($1, $2, 1, 2, 0.5, $3, 10)", table)
		}
		if _, err := q.DB.Exec(ctx, sqlText, sid, tm, float64(100+i)); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	check := func(t *testing.T, r *readmodel.Reader) { checkBarScan(ctx, t, r, sid, t0, offsets) }
	t.Run("storage handle", func(t *testing.T) { check(t, readmodel.On(q)) })
	t.Run("direct connection", func(t *testing.T) {
		r, closeFn, err := readmodel.Connect(ctx, readmodel.ConnectOptions{URL: os.Getenv(env), DBType: dbType, DataDir: dataDir})
		if err != nil {
			t.Fatal(err)
		}
		defer closeFn()
		check(t, r)
	})
}

func checkBarScan(ctx context.Context, t *testing.T, r *readmodel.Reader, sid int32, t0 int64, offsets []int64) {
	t.Helper()
	const min = int64(60_000)
	win := func(q readmodel.CloseQuery) []int64 {
		t.Helper()
		q.Sid, q.Timeframe = sid, "5m"
		rows, err := r.ReadCloses(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		var out []int64
		for _, row := range rows {
			out = append(out, row.TimeMS-t0)
		}
		return out
	}
	// the QuestDB WAL shows the rows asynchronously: wait until the last one is visible
	eventually(t, "scan rows", func() error {
		if got := win(readmodel.CloseQuery{FromMs: t0}); len(got) != len(offsets) {
			return fmt.Errorf("%d rows visible, want %d", len(got), len(offsets))
		}
		return nil
	})
	if got := win(readmodel.CloseQuery{FromMs: t0}); !slices.Equal(got, offsets) {
		t.Fatalf("all rows = %v, want %v (misaligned rows included, ascending)", got, offsets)
	}
	// closed interval: the row at the end label is in; exclusive: it is out; a misaligned row is a row
	if got := win(readmodel.CloseQuery{FromMs: t0, ToMs: t0 + 10*min}); !slices.Equal(got, offsets[:3]) {
		t.Fatalf("closed window = %v", got)
	}
	if got := win(readmodel.CloseQuery{FromMs: t0, ToMs: t0 + 10*min, EndExclusive: true}); !slices.Equal(got, offsets[:2]) {
		t.Fatalf("exclusive window = %v", got)
	}
	if got := win(readmodel.CloseQuery{FromMs: t0 + 5*min, ToMs: t0 + 12*min + min/2}); !slices.Equal(got, offsets[1:4]) {
		t.Fatalf("window ending on a misaligned label = %v", got)
	}
	rows, err := r.ReadCloses(ctx, readmodel.CloseQuery{Sid: sid, Timeframe: "5m", FromMs: t0, ToMs: t0, Fields: []string{"close", "volume"}})
	if err != nil || len(rows) != 1 || rows[0].Values["close"] != 100.0 || rows[0].Values["volume"] != 10.0 || len(rows[0].Values) != 2 ||
		rows[0].EndMS != t0+5*min || rows[0].Ins == nil {
		t.Fatalf("fields read = %+v err=%v", rows, err)
	}
	for name, q := range map[string]readmodel.CloseQuery{
		"no sid":         {Timeframe: "5m"},
		"unknown sid":    {Sid: 2_000_000_000, Timeframe: "5m"},
		"aggregated tf":  {Sid: sid, Timeframe: "10m"},
		"unknown column": {Sid: sid, Timeframe: "5m", Fields: []string{"nosuchcol"}},
		"injection":      {Sid: sid, Timeframe: "5m", Fields: []string{"close; drop table x"}},
		"bad window":     {Sid: sid, Timeframe: "5m", FromMs: 10, ToMs: 5},
		"too many rows":  {Sid: sid, Timeframe: "5m", FromMs: t0, Limit: 3},
	} {
		if _, err := r.ReadCloses(ctx, q); !isArgument(err) {
			t.Errorf("ReadCloses %s: err = %v, want ErrArgument", name, err)
		}
	}

	stat, err := r.BarStats(ctx, readmodel.BarStatQuery{Sid: sid, Timeframe: "5m", FromMs: t0, ToMs: t0 + 60*min})
	if err != nil {
		t.Fatal(err)
	}
	wantGap := []readmodel.BarGap{{PrevMs: t0 + 12*min + min/2, NextMs: t0 + 40*min}}
	if !stat.Found || stat.Aligned != 5 || stat.Misaligned != 2 || stat.FirstMs != t0 || stat.LastMs != t0+45*min ||
		!slices.Equal(stat.Gaps, wantGap) || stat.GapsTruncated {
		t.Fatalf("stat = %+v, want 5 aligned 2 misaligned first %d last %d gaps %v", stat, t0, t0+45*min, wantGap)
	}
	// a wider threshold forgives the hole; a window with no row is not found; a window cuts the counts
	if wide, err := r.BarStats(ctx, readmodel.BarStatQuery{Sid: sid, Timeframe: "5m", FromMs: t0, ToMs: t0 + 60*min, GapBars: 100}); err != nil || len(wide.Gaps) != 0 || wide.Gaps == nil {
		t.Fatalf("wide threshold = %+v err=%v", wide, err)
	}
	if none, err := r.BarStats(ctx, readmodel.BarStatQuery{Sid: sid, Timeframe: "5m", FromMs: t0 + 24*60*min, ToMs: t0 + 25*60*min}); err != nil || none.Found || none.Aligned != 0 || none.Gaps == nil {
		t.Fatalf("empty window = %+v err=%v", none, err)
	}
	if part, err := r.BarStats(ctx, readmodel.BarStatQuery{Sid: sid, Timeframe: "5m", FromMs: t0, ToMs: t0 + 11*min}); err != nil || part.Aligned != 3 || part.Misaligned != 0 || part.LastMs != t0+10*min {
		t.Fatalf("partial window = %+v err=%v", part, err)
	}
	if _, err := r.BarStats(ctx, readmodel.BarStatQuery{Sid: sid, Timeframe: "7x"}); !isArgument(err) {
		t.Errorf("BarStats bad timeframe: err = %v", err)
	}
}
