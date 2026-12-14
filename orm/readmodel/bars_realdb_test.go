package readmodel_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/banbox/banbot/orm/readmodel/readmodeltest"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestRealDBQuestBars(t *testing.T) { realDBBars(t, ormtest.RealDBQuestEnv, "questdb") }

func TestRealDBTimescaleBars(t *testing.T) { realDBBars(t, ormtest.RealDBPgEnv, "timescale") }

// realDBBars writes bars, factors and an unfinished bar through the runtime's write paths and reads them back
// through the read model on both a storage handle and the direct read-only connection.
func realDBBars(t *testing.T, env, dbType string) {
	st, dataDir := storagetest.RealDBOpen(t, env, dbType)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	seed := readmodeltest.Seed(ctx, t, st, dataDir)
	bars := readmodeltest.SeedBars(ctx, t, st, seed)

	q, conn, err := st.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Release)
	t.Run("storage handle", func(t *testing.T) { checkBars(ctx, t, readmodel.On(q), seed, bars) })
	t.Run("direct connection", func(t *testing.T) {
		r, closeFn, err := readmodel.Connect(ctx, readmodel.ConnectOptions{URL: os.Getenv(env), DBType: dbType, DataDir: dataDir})
		if err != nil {
			t.Fatal(err)
		}
		defer closeFn()
		checkBars(ctx, t, r, seed, bars)
	})
}

// walkBars reads every page of q and returns the rows in the order read.
func walkBars(ctx context.Context, t *testing.T, r *readmodel.Reader, q readmodel.BarQuery) []*orm.DataSeries {
	t.Helper()
	var out []*orm.DataSeries
	for pages := 0; ; pages++ {
		page, err := r.ReadBars(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		if pages > 100 || len(page.Items) > q.Limit {
			t.Fatalf("page %d holds %d rows (limit %d)", pages, len(page.Items), q.Limit)
		}
		out = append(out, page.Items...)
		if q.Cursor = page.Next; q.Cursor == "" {
			return out
		}
	}
}

func checkBars(ctx context.Context, t *testing.T, r *readmodel.Reader, seed *readmodeltest.Seeded, bars *readmodeltest.BarsSeeded) {
	t.Helper()
	fam := bars.Ins.BarFamily()
	base := readmodel.BarQuery{Sid: bars.Sid, Timeframe: "1m", Limit: 70}

	// QuestDB shows the WAL rows asynchronously: wait until the last bar is visible.
	eventually(t, "bars", func() error {
		page, err := r.ReadBars(ctx, readmodel.BarQuery{Sid: bars.Sid, Timeframe: "1m", Order: readmodel.OrderDesc, Limit: 1})
		if err != nil {
			return err
		}
		if len(page.Items) != 1 || page.Items[0].TimeMS != bars.Times[len(bars.Times)-1] {
			return fmt.Errorf("newest bar = %+v", page.Items)
		}
		return nil
	})

	// ascending pages walk every bar once, in order, with the written values
	asc := walkBars(ctx, t, r, base)
	if len(asc) != len(bars.Times) {
		t.Fatalf("asc walk read %d rows, want %d", len(asc), len(bars.Times))
	}
	for i, row := range asc {
		if row.TimeMS != bars.Times[i] || row.Sid != bars.Sid || row.TimeFrame != "1m" || !row.Closed || row.Ins == nil {
			t.Fatalf("row %d = %+v", i, row)
		}
		if want := row.TimeMS + 60_000; row.EndMS != want {
			t.Fatalf("row %d ends at %d, want %d", i, row.EndMS, want)
		}
		for _, name := range fam.FieldNames() { // family columns: the engine's NULL and zero-fill semantics
			if want := fam.WriteValue(bars.Rows[i].Values, name); !reflect.DeepEqual(row.Values[name], want) {
				t.Fatalf("row %d column %s = %#v, want %#v", i, name, row.Values[name], want)
			}
		}
		if _, ok := row.Values[bars.Ext]; ok {
			t.Fatalf("the default projection returned the extension column")
		}
	}

	// the same bars newest first, paged downwards
	descQuery := base
	descQuery.Order = readmodel.OrderDesc
	desc := walkBars(ctx, t, r, descQuery)
	slices.Reverse(desc)
	if len(desc) != len(asc) {
		t.Fatalf("desc walk read %d rows, want %d", len(desc), len(asc))
	}
	for i := range desc {
		if desc[i].TimeMS != asc[i].TimeMS || !reflect.DeepEqual(desc[i].Values, asc[i].Values) {
			t.Fatalf("desc row %d differs from asc: %+v vs %+v", i, desc[i], asc[i])
		}
	}

	// a window cuts on labels: [day 2 start, day 2 start + 5m)
	win, err := r.ReadBars(ctx, readmodel.BarQuery{Sid: bars.Sid, Timeframe: "1m", StartMs: bars.DayStarts[1], EndMs: bars.DayStarts[1] + 300_000})
	if err != nil || len(win.Items) != 5 || win.Items[0].TimeMS != bars.DayStarts[1] || win.Next != "" {
		t.Fatalf("window = %+v err=%v", win, err)
	}
	// holes between days: a window over the gap is empty, not an error
	gap, err := r.ReadBars(ctx, readmodel.BarQuery{Sid: bars.Sid, Timeframe: "1m", StartMs: bars.DayStarts[2] - 3_600_000, EndMs: bars.DayStarts[2] - 60_000})
	if err != nil || len(gap.Items) != 0 || gap.Items == nil || gap.Next != "" {
		t.Fatalf("empty window = %+v err=%v", gap, err)
	}

	// arbitrary columns: "*" returns every column of the stored table, the extension column included, with NULLs
	all, err := r.ReadBars(ctx, readmodel.BarQuery{Sid: bars.Sid, Timeframe: "1m", Fields: []string{"*"}, Limit: 10})
	if err != nil || len(all.Items) != 10 {
		t.Fatalf("all columns = %+v err=%v", all, err)
	}
	if !slices.Contains(all.Columns, bars.Ext) {
		t.Fatalf("columns %v lack the extension column", all.Columns)
	}
	for i, row := range all.Items {
		if got, want := row.Values[bars.Ext], float64(i)*2; got != want {
			t.Fatalf("row %d %s = %#v, want %v", i, bars.Ext, got, want)
		}
		if len(row.Values) != len(all.Columns) {
			t.Fatalf("row %d has %d values for %d columns", i, len(row.Values), len(all.Columns))
		}
	}
	hasNull := false
	for _, row := range all.Items {
		for _, v := range row.Values {
			hasNull = hasNull || v == nil
		}
	}
	if !hasNull {
		t.Fatalf("no NULL came through: the seeded rows write NULL family columns")
	}
	proj, err := r.ReadBars(ctx, readmodel.BarQuery{Sid: bars.Sid, Timeframe: "1m", Fields: []string{"close", bars.Ext}, Limit: 3})
	if err != nil || len(proj.Items) != 3 || len(proj.Items[0].Values) != 2 || !reflect.DeepEqual(proj.Columns, []string{"close", bars.Ext}) {
		t.Fatalf("projection = %+v err=%v", proj, err)
	}
	// JSON form: NULL is null, the page is encodable
	raw, err := json.Marshal(all)
	if err != nil || !json.Valid(raw) {
		t.Fatalf("page JSON: %v %s", err, raw)
	}

	// a timeframe that is not stored is built from 1m exactly as the engine does (60 1m bars of a day = 20 bars)
	three, err := r.ReadBars(ctx, readmodel.BarQuery{Sid: bars.Sid, Timeframe: "3m", Limit: 100})
	if err != nil || len(three.Items) != 60 || three.Items[0].TimeMS != bars.Times[0] {
		t.Fatalf("3m bars = %d err=%v", len(three.Items), err)
	}
	if want := asc[0].Values["high"].(float64); three.Items[0].Values["open"] != asc[0].Values["open"] || three.Items[0].Values["high"].(float64) != math.Max(want, math.Max(asc[1].Values["high"].(float64), asc[2].Values["high"].(float64))) {
		t.Fatalf("3m bar = %+v from %+v", three.Items[0].Values, asc[:3])
	}

	checkAdjust(ctx, t, r, bars)
	checkUnfinished(ctx, t, r, bars)
	checkCoverageGaps(ctx, t, r, bars)

	// argument errors are ErrArgument, never a database failure
	for name, q := range map[string]readmodel.BarQuery{
		"no sid":        {Timeframe: "1m"},
		"unknown sid":   {Sid: 2_000_000_000, Timeframe: "1m"},
		"bad timeframe": {Sid: bars.Sid, Timeframe: "7x"},
		"bad limit":     {Sid: bars.Sid, Timeframe: "1m", Limit: readmodel.MaxBarLimit + 1},
		"bad cursor":    {Sid: bars.Sid, Timeframe: "1m", Cursor: "zz"},
		"bad order":     {Sid: bars.Sid, Timeframe: "1m", Order: "up"},
		"bad adjust":    {Sid: bars.Sid, Timeframe: "1m", Adjust: "fwd"},
		"bad window":    {Sid: bars.Sid, Timeframe: "1m", StartMs: 10, EndMs: 5},
		"star on 3m":    {Sid: bars.Sid, Timeframe: "3m", Fields: []string{"*"}},
	} {
		if _, err := r.ReadBars(ctx, q); err == nil || !isArgument(err) {
			t.Errorf("%s: err = %v, want ErrArgument", name, err)
		}
	}
}

func isArgument(err error) bool { return err != nil && errors.Is(err, readmodel.ErrArgument) }

func checkAdjust(ctx context.Context, t *testing.T, r *readmodel.Reader, bars *readmodeltest.BarsSeeded) {
	t.Helper()
	raw, err := r.ReadBars(ctx, readmodel.BarQuery{Sid: bars.Sid, Timeframe: "1m", Limit: 200})
	if err != nil || raw.Adjust != readmodel.AdjustNone || len(raw.Items) != 180 {
		t.Fatalf("raw = %d err=%v", len(raw.Items), err)
	}
	factors, err := r.AdjustFactors(ctx, bars.Sid)
	if err != nil || len(factors) != 1 || factors[0].StartMs != bars.FactorFrom || factors[0].Factor != bars.Factor || factors[0].Share != 1 {
		t.Fatalf("factors = %+v err=%v", factors, err)
	}
	// post: the point multiplies prices from its start; before it the factor is 1
	post, err := r.ReadBars(ctx, readmodel.BarQuery{Sid: bars.Sid, Timeframe: "1m", Limit: 200, Adjust: readmodel.AdjustPost})
	if err != nil || post.Adjust != readmodel.AdjustPost || len(post.Items) != len(raw.Items) {
		t.Fatalf("post = %+v err=%v", post, err)
	}
	// pre (anchor: the newest point): bars before the point are scaled down by it, later bars stay raw
	pre, err := r.ReadBars(ctx, readmodel.BarQuery{Sid: bars.Sid, Timeframe: "1m", Limit: 200, Adjust: readmodel.AdjustPre})
	if err != nil || pre.Adjust != readmodel.AdjustPre || pre.AnchorMs != bars.FactorFrom {
		t.Fatalf("pre = %+v err=%v", pre, err)
	}
	for i, row := range raw.Items {
		wantPost, wantPre := 1.0, 1.0
		if row.TimeMS >= bars.FactorFrom {
			wantPost = bars.Factor
		} else {
			wantPre = 1 / bars.Factor
		}
		for name, ratio := range map[string]float64{"close": 1, "open": 1} {
			_ = ratio
			rv, ok := row.Values[name].(float64)
			if !ok {
				t.Fatalf("raw %s = %#v", name, row.Values[name])
			}
			if got := post.Items[i].Values[name].(float64); math.Abs(got-rv*wantPost) > 1e-9 {
				t.Fatalf("post row %d %s = %v, want %v", i, name, got, rv*wantPost)
			}
			if got := pre.Items[i].Values[name].(float64); math.Abs(got-rv*wantPre) > 1e-9 {
				t.Fatalf("pre row %d %s = %v, want %v", i, name, got, rv*wantPre)
			}
		}
		// columns the engine does not scale pass through unchanged, NULLs stay NULL
		for _, col := range []string{"p51_ext"} {
			if !reflect.DeepEqual(pre.Items[i].Values[col], row.Values[col]) {
				t.Fatalf("pre row %d %s = %#v, want %#v", i, col, pre.Items[i].Values[col], row.Values[col])
			}
		}
	}
	// the anchor moves the price space: anchored before the point nothing is scaled in pre mode
	early, err := r.ReadBars(ctx, readmodel.BarQuery{Sid: bars.Sid, Timeframe: "1m", Limit: 200, Adjust: readmodel.AdjustPre, AnchorMs: bars.DayStarts[0]})
	if err != nil || early.Items[0].Values["close"] != raw.Items[0].Values["close"] {
		t.Fatalf("pre anchored before the point = %+v err=%v", early, err)
	}
	// custom columns survive an adjusted read untouched
	star, err := r.ReadBars(ctx, readmodel.BarQuery{Sid: bars.Sid, Timeframe: "1m", Limit: 5, Fields: []string{"*"}, Adjust: readmodel.AdjustPost})
	if err != nil || star.Items[0].Values[bars.Ext] != 0.0 {
		t.Fatalf("adjusted * read = %+v err=%v", star, err)
	}
}

func checkUnfinished(ctx context.Context, t *testing.T, r *readmodel.Reader, bars *readmodeltest.BarsSeeded) {
	t.Helper()
	eventually(t, "unfinished bar", func() error {
		got, err := r.UnfinishedBar(ctx, bars.Sid, "5m")
		if err != nil {
			return err
		}
		if got == nil {
			return fmt.Errorf("no cached bar")
		}
		bar := got.Bar
		if bar.Closed || bar.TimeMS != bars.Unfinished.Time || bar.Values["open"] != bars.Unfinished.Open || bar.Values["high"] != bars.Unfinished.High ||
			bar.Values["low"] != bars.Unfinished.Low || bar.Values["close"] != bars.Unfinished.Close || bar.Values["volume"] != bars.Unfinished.Volume {
			return fmt.Errorf("unfinished bar = %+v", bar)
		}
		if got.StopMs != bars.Unfinished.Time+300_000 || got.ExpireMs <= 0 {
			return fmt.Errorf("stop %d expire %d", got.StopMs, got.ExpireMs)
		}
		if raw, err := json.Marshal(got); err != nil || !json.Valid(raw) {
			return fmt.Errorf("JSON %v %s", err, raw)
		}
		return nil
	})
	if got, err := r.UnfinishedBar(ctx, bars.Sid, "1h"); err != nil || got != nil {
		t.Fatalf("a timeframe without a cached bar = %+v err=%v", got, err)
	}
	if _, err := r.UnfinishedBar(ctx, 2_000_000_000, "5m"); !isArgument(err) {
		t.Fatalf("unknown sid: %v", err)
	}
}

func checkCoverageGaps(ctx context.Context, t *testing.T, r *readmodel.Reader, bars *readmodeltest.BarsSeeded) {
	t.Helper()
	// Insert records the written span of each registered write: one write of three days = one span from the
	// first label to the label after the last bar of the calendar. The seed has holes between days, so the
	// window around them has gaps unless the write recorded one span.
	var cov *readmodel.BarCoverage
	eventually(t, "bar coverage", func() error {
		got, err := r.BarCoverage(ctx, readmodel.BarCoverageQuery{Sid: bars.Sid, Timeframe: "1m", StartMs: bars.DayStarts[0] - 3_600_000, EndMs: bars.DayStarts[2] + 7_200_000})
		if err != nil {
			return err
		}
		if len(got.Covered) == 0 {
			return fmt.Errorf("no covered span yet")
		}
		cov = got
		return nil
	})
	if cov.StartMs != bars.DayStarts[0]-3_600_000 || cov.Empty == nil || cov.Gaps == nil {
		t.Fatalf("coverage = %+v", cov)
	}
	// covered + empty + gaps tile the window exactly
	var tiles []readmodel.Span
	tiles = append(tiles, cov.Covered...)
	tiles = append(tiles, cov.Empty...)
	tiles = append(tiles, cov.Gaps...)
	slices.SortFunc(tiles, func(a, b readmodel.Span) int { return int(a.StartMs - b.StartMs) })
	at := cov.StartMs
	for _, s := range tiles {
		if s.StartMs != at || s.StopMs <= s.StartMs {
			t.Fatalf("tiles do not cover the window: %+v", tiles)
		}
		at = s.StopMs
	}
	if at != cov.EndMs {
		t.Fatalf("tiles end at %d, window ends at %d: %+v", at, cov.EndMs, tiles)
	}
	// the hour before the first bar was never fetched: it is a gap
	if first := cov.Gaps[0]; first.StartMs != cov.StartMs {
		t.Fatalf("gaps = %+v, want the hour before the data first", cov.Gaps)
	}
	// 3m is answered from the stored 1m coverage
	if c3, err := r.BarCoverage(ctx, readmodel.BarCoverageQuery{Sid: bars.Sid, Timeframe: "3m", StartMs: cov.StartMs, EndMs: cov.EndMs}); err != nil || !reflect.DeepEqual(c3.Covered, cov.Covered) {
		t.Fatalf("3m coverage = %+v err=%v", c3, err)
	}
}
