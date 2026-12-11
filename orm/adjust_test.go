package orm

import (
	"math"
	"testing"

	"github.com/banbox/banbot/core"
)

func adjBar(ms int64, price, volume float64) *DataSeries {
	return &DataSeries{Source: SeriesSourceKline, Sid: 7, TimeMS: ms, EndMS: ms + 1, TimeFrame: "1d", Closed: true,
		Values: map[string]any{"open": price, "high": price + 1, "low": price - 1, "close": price,
			"volume": volume, FieldAmount: price * volume, FieldPreClose: price - 0.5, FieldLimitUp: price * 1.1,
			FieldLimitDown: price * 0.9, "note": "x", "missing": nil}}
}

func nearly(a, b float64) bool { return math.Abs(a-b) <= 1e-9*math.Max(1, math.Abs(b)) }

func fval(t *testing.T, row *DataSeries, key string) float64 {
	t.Helper()
	val, err := row.FloatValue(key)
	if err != nil {
		t.Fatalf("%s: %v", key, err)
	}
	return val
}

// A 2-for-1 split at t=300 after a close of 100 (ex-price 50), then a cash dividend of 2 at t=500 after a close
// of 50 (ex-price 48): F = 2 from 300, 2*50/48 from 500; shares double at 300.
func splitDividendLine() *FactorLine {
	return NewFactorLine(7, []AdjPoint{
		{StartMS: 500, Factor: 2 * 50.0 / 48.0, Share: 2},
		{StartMS: 300, Factor: 2, Share: 2},
	})
}

func TestFactorLineRatiosAllModes(t *testing.T) {
	line := splitDividendLine()
	cases := []struct {
		mode            int
		barMS, anchorMS int64
		price, volume   float64
	}{
		{core.AdjNone, 100, 600, 1, 1},
		{core.AdjBehind, 100, 600, 1, 1},
		{core.AdjBehind, 300, 600, 2, 0.5},
		{core.AdjBehind, 500, 600, 2 * 50.0 / 48.0, 0.5},
		{core.AdjFront, 100, 600, 48.0 / 100.0, 2},
		{core.AdjFront, 300, 600, 48.0 / 50.0, 1},
		{core.AdjFront, 500, 600, 1, 1},
		// anchored before the dividend: no look-ahead, the dividend is not applied yet
		{core.AdjFront, 100, 400, 0.5, 2},
		{core.AdjFront, 300, 400, 1, 1},
		// anchored before everything
		{core.AdjFront, 100, 200, 1, 1},
	}
	for _, c := range cases {
		price, volume := line.Ratios(c.mode, c.barMS, c.anchorMS)
		if !nearly(price, c.price) || !nearly(volume, c.volume) {
			t.Errorf("mode %d bar %d anchor %d: got %v/%v want %v/%v", c.mode, c.barMS, c.anchorMS, price, volume, c.price, c.volume)
		}
	}
	var empty *FactorLine
	if p, v := empty.Ratios(core.AdjFront, 1, 2); p != 1 || v != 1 || !empty.Empty() {
		t.Fatalf("nil line must not adjust")
	}
}

func TestAdjustScalesFieldsByClassAndKeepsNewestRaw(t *testing.T) {
	line := splitDividendLine()
	rows := []*DataSeries{adjBar(100, 100, 1000), adjBar(300, 50, 2000), adjBar(500, 48, 3000)}
	raw0 := *rows[0]
	out := line.Adjust(rows, core.AdjFront, 500)
	if len(out) != 3 {
		t.Fatalf("rows: %d", len(out))
	}
	// the newest bar is the raw one: same pointer, no factor key, bit-identical prices
	if out[2] != rows[2] {
		t.Fatalf("newest bar must be returned untouched")
	}
	if _, has := out[2].Values[FieldFactor]; has || out[2].AdjFactor() != 1 {
		t.Fatalf("raw bar must not carry a factor")
	}
	first := out[0]
	if first == rows[0] {
		t.Fatalf("adjusted row must be a copy")
	}
	ratio := 48.0 / 100.0
	for _, key := range []string{"open", "high", "low", "close", FieldPreClose, FieldLimitUp, FieldLimitDown} {
		if got, want := fval(t, first, key), fval(t, rows[0], key)*ratio; !nearly(got, want) {
			t.Errorf("%s: got %v want %v", key, got, want)
		}
	}
	if got := fval(t, first, "volume"); !nearly(got, 2000) {
		t.Errorf("volume must be inverse-scaled by the split only: %v", got)
	}
	if got := fval(t, first, FieldAmount); got != 100*1000 {
		t.Errorf("amount must not change: %v", got)
	}
	if first.Values["note"] != "x" {
		t.Errorf("non-numeric extension field changed: %v", first.Values["note"])
	}
	if val, has := first.Values["missing"]; !has || val != nil {
		t.Errorf("NULL must stay a present nil: %v %v", val, has)
	}
	if !nearly(first.AdjFactor(), ratio) || first.Adj == nil || !nearly(first.Adj.CumFactor, ratio) || first.Adj.VolFactor != 2 {
		t.Errorf("factor bookkeeping: %v %+v", first.AdjFactor(), first.Adj)
	}
	if raw, err := first.RawFloat("close"); err != nil || !nearly(raw, 100) {
		t.Errorf("raw close: %v %v", raw, err)
	}
	if raw, err := first.RawFloat("volume"); err != nil || !nearly(raw, 1000) {
		t.Errorf("raw volume: %v %v", raw, err)
	}
	// the input rows are never modified
	if rows[0].Values["close"] != raw0.Values["close"] || rows[0].Adj != nil {
		t.Fatalf("input row modified")
	}
	// between split and dividend only the dividend applies; volume is unchanged
	mid := out[1]
	if !nearly(fval(t, mid, "close"), 48) || fval(t, mid, "volume") != 2000 {
		t.Errorf("middle bar: %v", mid.Values)
	}

	post := line.Adjust(rows, core.AdjBehind, 0)
	if post[0] != rows[0] {
		t.Fatalf("post: the oldest segment is raw")
	}
	if !nearly(fval(t, post[1], "close"), 100) || !nearly(fval(t, post[1], "volume"), 1000) {
		t.Errorf("post after split: %v", post[1].Values)
	}
	if !nearly(fval(t, post[2], "close"), 100) || !nearly(post[2].AdjFactor(), 2*50.0/48.0) {
		t.Errorf("post after dividend: %v", post[2].Values)
	}

	none := line.Adjust(rows, core.AdjNone, 500)
	if &none[0] != &rows[0] {
		t.Fatalf("none must return the input slice")
	}
}

func TestAdjustRightsIssue(t *testing.T) {
	// 3 new shares per 10 at 8 after a close of 12: ex-price (12 + 8*0.3) / 1.3
	exPrice := (12 + 8*0.3) / 1.3
	line := NewFactorLine(7, []AdjPoint{{StartMS: 200, Factor: 12 / exPrice, Share: 1.3}})
	out := line.Adjust([]*DataSeries{adjBar(100, 12, 1000), adjBar(200, exPrice, 1300)}, core.AdjFront, 200)
	if !nearly(fval(t, out[0], "close"), exPrice) || !nearly(fval(t, out[0], "volume"), 1300) {
		t.Fatalf("rights: %v", out[0].Values)
	}
	if out[1].AdjFactor() != 1 || fval(t, out[1], "close") != exPrice {
		t.Fatalf("newest bar must be raw")
	}
}

func TestAdjustExtensionColumnsFollowRegisteredRule(t *testing.T) {
	RegisterFieldAdjRule("my_vwap", AdjScalePrice)
	RegisterFieldAdjRule("my_shares", AdjScaleVolume)
	t.Cleanup(func() {
		fieldAdjRulesMu.Lock()
		delete(fieldAdjRules, "my_vwap")
		delete(fieldAdjRules, "my_shares")
		fieldAdjRulesMu.Unlock()
	})
	if RegisterFieldAdjRule("", AdjScalePrice) || RegisterFieldAdjRule("x", 9) {
		t.Fatalf("invalid rules must be rejected")
	}
	line := NewFactorLine(7, []AdjPoint{{StartMS: 200, Factor: 2, Share: 2}})
	row := adjBar(100, 10, 100)
	row.Values["my_vwap"], row.Values["my_shares"], row.Values["my_score"] = 10.0, int64(100), 3.0
	out := line.Adjust([]*DataSeries{row}, core.AdjFront, 200)[0]
	if fval(t, out, "my_vwap") != 5 || fval(t, out, "my_shares") != 200 || fval(t, out, "my_score") != 3 {
		t.Fatalf("extension columns: %v", out.Values)
	}
	if _, isInt := out.Values["my_score"].(float64); !isInt {
		t.Fatalf("untouched field keeps its type")
	}
}

func TestFactorLineEvents(t *testing.T) {
	line := splitDividendLine()
	ins := &Instrument{ID: 7, Symbol: "X"}
	events := line.Events(ins, math.MinInt64, 1000)
	if len(events) != 2 {
		t.Fatalf("events: %d", len(events))
	}
	split, div := events[0], events[1]
	if split.Kind != AdjEventCorpAction || split.TimeMS != 300 || split.PriceRatio != 0.5 || split.ShareRatio != 2 ||
		split.PrevFactor != 1 || split.Factor != 2 || split.Ins != ins || split.Sid != 7 {
		t.Fatalf("split event: %+v", split)
	}
	if div.TimeMS != 500 || !nearly(div.PriceRatio, 48.0/50.0) || div.ShareRatio != 1 {
		t.Fatalf("dividend event: %+v", div)
	}
	if got := line.Events(ins, 300, 499); len(got) != 0 {
		t.Fatalf("no event inside a segment: %v", got)
	}
	if evt := line.EventAt(ins, 500); evt == nil || evt.TimeMS != 500 {
		t.Fatalf("EventAt: %+v", evt)
	}
	if evt := line.EventAt(ins, 400); evt != nil {
		t.Fatalf("EventAt inside a segment: %+v", evt)
	}
	if next, ok := line.NextChange(300); !ok || next.StartMS != 500 {
		t.Fatalf("NextChange: %+v %v", next, ok)
	}
	if _, ok := line.NextChange(500); ok {
		t.Fatalf("no change after the last point")
	}
	// a roll of a continuous series: contracts change, shares do not
	roll := NewFactorLine(9, []AdjPoint{{StartMS: 100, Factor: 1, SubID: 11}, {StartMS: 200, Factor: 1.02, SubID: 12}})
	rolls := roll.Events(nil, 100, 300)
	if len(rolls) != 1 || rolls[0].Kind != AdjEventRoll || rolls[0].PrevSubID != 11 || rolls[0].SubID != 12 ||
		rolls[0].ShareRatio != 1 || !nearly(rolls[0].PriceRatio, 1/1.02) {
		t.Fatalf("roll event: %+v", rolls)
	}
}

func TestRescaleSeriesMovesAdjustedRowToNewAnchor(t *testing.T) {
	line := splitDividendLine()
	rows := []*DataSeries{adjBar(100, 100, 1000)}
	// adjusted before the dividend, then moved over it: the same as adjusting directly with the later anchor
	old := line.Adjust(rows, core.AdjFront, 400)[0]
	moved := RescaleSeries(old, 48.0/50.0, 1)
	direct := line.Adjust(rows, core.AdjFront, 500)[0]
	for _, key := range []string{"open", "high", "low", "close", "volume", FieldAmount} {
		if !nearly(fval(t, moved, key), fval(t, direct, key)) {
			t.Errorf("%s: moved %v direct %v", key, fval(t, moved, key), fval(t, direct, key))
		}
	}
	if !nearly(moved.AdjFactor(), direct.AdjFactor()) || moved.Adj == old.Adj {
		t.Errorf("factor after rescale: %v want %v", moved.AdjFactor(), direct.AdjFactor())
	}
	if RescaleSeries(old, 1, 1) != old || RescaleSeries(nil, 2, 2) != nil {
		t.Fatalf("identity rescale must return the row")
	}
}

func TestParseAdjMode(t *testing.T) {
	for name, want := range map[string]int{"": core.AdjFront, "pre": core.AdjFront, " Post ": core.AdjBehind, "none": core.AdjNone} {
		got, err := ParseAdjMode(name)
		if err != nil || got != want || (name != "" && AdjModeName(got) != map[int]string{core.AdjFront: "pre", core.AdjBehind: "post", core.AdjNone: "none"}[want]) {
			t.Errorf("%q: %v %v", name, got, err)
		}
	}
	if _, err := ParseAdjMode("forward"); err == nil {
		t.Fatalf("unknown mode must fail")
	}
}

// The non-adjusted paths must not allocate: an instrument without factors, mode none, and the newest segment
// under pre (every bar after the last ex-date).
func TestAdjustAllocatesNothingWhenRatioIsOne(t *testing.T) {
	line := splitDividendLine()
	rows := []*DataSeries{adjBar(500, 48, 1), adjBar(600, 49, 1)}
	var empty *FactorLine
	for name, fn := range map[string]func(){
		"no line":        func() { _ = empty.Adjust(rows, core.AdjFront, 600) },
		"mode none":      func() { _ = line.Adjust(rows, core.AdjNone, 600) },
		"newest segment": func() { _ = line.Adjust(rows, core.AdjFront, 600) },
	} {
		if allocs := testing.AllocsPerRun(100, fn); allocs != 0 {
			t.Errorf("%s: %v allocs", name, allocs)
		}
	}
}

func BenchmarkAdjustNoFactors(b *testing.B) {
	rows := []*DataSeries{adjBar(500, 48, 1)}
	var line *FactorLine
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = line.Adjust(rows, core.AdjFront, 600)
	}
}

func BenchmarkAdjustNewestSegment(b *testing.B) {
	rows := []*DataSeries{adjBar(500, 48, 1)}
	line := splitDividendLine()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = line.Adjust(rows, core.AdjFront, 600)
	}
}

func BenchmarkAdjustOldSegment(b *testing.B) {
	rows := []*DataSeries{adjBar(100, 100, 1)}
	line := splitDividendLine()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = line.Adjust(rows, core.AdjFront, 600)
	}
}
