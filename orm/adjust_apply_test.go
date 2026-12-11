package orm

import (
	"context"
	"math"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func adjNear(a, b float64) bool {
	return math.Abs(a-b) <= 1e-9*math.Max(1, math.Max(math.Abs(a), math.Abs(b)))
}

// adjTestBars are daily bars on days from..to with the given closes; volume 1000, buy volume 400, quote 5000.
func adjTestBars(from int, closes ...float64) []*banexg.Kline {
	bars := make([]*banexg.Kline, 0, len(closes))
	for i, c := range closes {
		bars = append(bars, &banexg.Kline{Time: int64(from+i) * adjTestDay, Open: c - 0.1, High: c + 0.2, Low: c - 0.3, Close: c,
			Volume: 1000, BuyVolume: 400, Quote: 5000})
	}
	return bars
}

// adjScenario is a raw price history with the events that happened in it.
type adjScenario struct {
	name   string
	bars   []*banexg.Kline
	points []AdjPoint // the cumulative line the events give
}

func adjScenarios() []adjScenario {
	rightsEx := (10 + 8*0.3) / 1.3 // theoretical ex-rights price of 3-for-10 at 8 on a close of 10
	return []adjScenario{
		{
			// 2-for-1 on day 13: the close before is 20
			name:   "split",
			bars:   adjTestBars(10, 19, 19.5, 20, 10.1, 10.2),
			points: []AdjPoint{{StartMS: 13 * adjTestDay, Factor: 2, Share: 2}},
		},
		{
			// 0.5 per share on day 12: the close before is 10
			name:   "cash dividend",
			bars:   adjTestBars(10, 9.8, 10, 9.6, 9.7),
			points: []AdjPoint{{StartMS: 12 * adjTestDay, Factor: 10 / 9.5, Share: 1}},
		},
		{
			name:   "rights issue",
			bars:   adjTestBars(10, 9.9, 10, 9.5, 9.4),
			points: []AdjPoint{{StartMS: 12 * adjTestDay, Factor: 10 / rightsEx, Share: 1.3}},
		},
		{
			// dividend on day 11 (close 10), split on day 13 (close 20), rights on day 15 (close 10)
			name: "several events",
			bars: adjTestBars(10, 10, 19.5, 20, 10, 10, 9.6, 9.7),
			points: []AdjPoint{
				{StartMS: 11 * adjTestDay, Factor: 10 / 9.5, Share: 1},
				{StartMS: 13 * adjTestDay, Factor: 10 / 9.5 * 2, Share: 2},
				{StartMS: 15 * adjTestDay, Factor: 10 / 9.5 * 2 * 10 / rightsEx, Share: 2.6},
			},
		},
	}
}

func TestApplyAdjMathsInAllModes(t *testing.T) {
	for _, sc := range adjScenarios() {
		t.Run(sc.name, func(t *testing.T) {
			line := NewFactorLine(7, sc.points)
			newest := sc.bars[len(sc.bars)-1]
			adjs := line.Segments(core.AdjNone, 0, newest.Time+adjTestDay)
			raw := make([]banexg.Kline, len(sc.bars))
			for i, bar := range sc.bars {
				raw[i] = *bar
			}
			check := func(mode int, price, volume func(at AdjPoint) float64) {
				t.Helper()
				got := ApplyAdj(adjs, sc.bars, mode, 0, 0)
				if len(got) != len(sc.bars) {
					t.Fatalf("mode %d: %d bars, want %d", mode, len(got), len(sc.bars))
				}
				for i, bar := range got {
					at := line.At(raw[i].Time)
					p, v := price(at), volume(at)
					if !adjNear(bar.Open, raw[i].Open*p) || !adjNear(bar.High, raw[i].High*p) || !adjNear(bar.Low, raw[i].Low*p) ||
						!adjNear(bar.Close, raw[i].Close*p) {
						t.Fatalf("mode %d bar %d: prices %+v, want raw %+v times %v", mode, i, bar, raw[i], p)
					}
					if !adjNear(bar.Volume, raw[i].Volume*v) || !adjNear(bar.BuyVolume, raw[i].BuyVolume*v) {
						t.Fatalf("mode %d bar %d: volumes %+v, want raw times %v", mode, i, bar, v)
					}
					if bar.Quote != raw[i].Quote || bar.Time != raw[i].Time {
						t.Fatalf("mode %d bar %d: turnover or time changed: %+v", mode, i, bar)
					}
					if *sc.bars[i] != raw[i] {
						t.Fatalf("mode %d: input bar %d was modified", mode, i)
					}
				}
			}
			one := func(AdjPoint) float64 { return 1 }
			end := line.At(newest.Time)
			check(core.AdjNone, one, one)
			check(core.AdjBehind, func(at AdjPoint) float64 { return at.Factor }, func(at AdjPoint) float64 { return 1 / at.Share })
			check(core.AdjFront, func(at AdjPoint) float64 { return at.Factor / end.Factor },
				func(at AdjPoint) float64 { return end.Share / at.Share })

			// none returns the input, pre leaves the newest bar raw (the same bar), post leaves the oldest raw
			if got := ApplyAdj(adjs, sc.bars, core.AdjNone, 0, 0); &got[0] != &sc.bars[0] {
				t.Fatal("mode none copied the bars")
			}
			pre := ApplyAdj(adjs, sc.bars, core.AdjFront, 0, 0)
			if pre[len(pre)-1] != newest {
				t.Fatalf("pre-adjusted newest bar is not the raw bar: %+v", pre[len(pre)-1])
			}
			post := ApplyAdj(adjs, sc.bars, core.AdjBehind, 0, 0)
			if post[0] != sc.bars[0] {
				t.Fatalf("post-adjusted oldest bar is not the raw bar: %+v", post[0])
			}
			// Across every ex-date the adjusted close is continuous with the theoretical ex-price, which is
			// what makes the adjusted series comparable: close(before) * step ratio = raw close(before) / step.
			for i, p := range sc.points {
				prevF := 1.0
				if i > 0 {
					prevF = sc.points[i-1].Factor
				}
				var before *banexg.Kline
				var idx int
				for j, bar := range sc.bars {
					if bar.Time < p.StartMS {
						before, idx = bar, j
					}
				}
				theoretical := before.Close * prevF / p.Factor // raw close before / step
				if want := theoretical * p.Factor / end.Factor; !adjNear(pre[idx].Close, want) {
					t.Fatalf("pre close before ex-date %d = %v, want the ex-price in today's terms %v", i, pre[idx].Close, want)
				}
				if want := before.Close * prevF; !adjNear(post[idx].Close, want) {
					t.Fatalf("post close before ex-date %d = %v, want %v", i, post[idx].Close, want)
				}
			}
			// The segments are not written to: they may be shared.
			for _, seg := range adjs {
				if seg.CumFactor != 1 || seg.VolFactor != 1 {
					t.Fatalf("ApplyAdj changed a segment: %+v", seg)
				}
			}

			// The DataSeries path (FactorLine.Adjust) gives the same numbers.
			rows := KLinesToSeries(&Instrument{ID: 7, Symbol: "S"}, "1d", sc.bars, nil, false, true)
			for _, mode := range []int{core.AdjFront, core.AdjBehind} {
				bars := ApplyAdj(adjs, sc.bars, mode, 0, 0)
				for i, row := range line.Adjust(rows, mode, newest.Time) {
					closeVal, _ := row.Values["close"].(float64)
					volume, _ := row.Values["volume"].(float64)
					if !adjNear(closeVal, bars[i].Close) || !adjNear(volume, bars[i].Volume) {
						t.Fatalf("mode %d row %d: series close=%v volume=%v, klines close=%v volume=%v", mode, i,
							closeVal, volume, bars[i].Close, bars[i].Volume)
					}
				}
			}

			// A segment applies its own ratios: pre as built for an anchor, post from its cumulative factors.
			built := line.Segments(core.AdjFront, newest.Time, newest.Time+adjTestDay)
			for _, seg := range built {
				var in []*banexg.Kline
				for _, bar := range sc.bars {
					if bar.Time >= seg.StartMS && bar.Time < seg.StopMS {
						in = append(in, bar)
					}
				}
				at := line.At(seg.StartMS)
				for i, bar := range seg.Apply(in, core.AdjFront) {
					if !adjNear(bar.Close, in[i].Close*at.Factor/end.Factor) || !adjNear(bar.Volume, in[i].Volume*end.Share/at.Share) {
						t.Fatalf("segment pre: %+v from %+v", bar, in[i])
					}
				}
				for i, bar := range seg.Apply(in, core.AdjBehind) {
					if !adjNear(bar.Close, in[i].Close*at.Factor) || !adjNear(bar.Volume, in[i].Volume/at.Share) {
						t.Fatalf("segment post: %+v from %+v", bar, in[i])
					}
				}
				if got := seg.Apply(in, core.AdjNone); len(got) != len(in) || (len(in) > 0 && got[0] != in[0]) {
					t.Fatal("segment mode none changed the bars")
				}
			}
		})
	}
}

func TestApplyAdjSplitKeepsTradedValue(t *testing.T) {
	sc := adjScenarios()[0]
	adjs := NewFactorLine(7, sc.points).Segments(core.AdjNone, 0, 20*adjTestDay)
	pre := ApplyAdj(adjs, sc.bars, core.AdjFront, 0, 0)
	// the last bar before the 2-for-1: half the price, twice the volume, the same value
	if before := pre[2]; !adjNear(before.Close, 10) || !adjNear(before.Volume, 2000) || !adjNear(before.Close*before.Volume, 20*1000) {
		t.Fatalf("pre-adjusted bar before the split = %+v", before)
	}
	post := ApplyAdj(adjs, sc.bars, core.AdjBehind, 0, 0)
	if after := post[3]; !adjNear(after.Close, 20.2) || !adjNear(after.Volume, 500) {
		t.Fatalf("post-adjusted bar after the split = %+v", after)
	}
}

func TestApplyAdjAnchorsAtTheLastReturnedBar(t *testing.T) {
	sc := adjScenarios()[3]
	line := NewFactorLine(7, sc.points)
	adjs := line.Segments(core.AdjNone, 0, 30*adjTestDay)
	// cut at day 14: the anchor is the bar of day 14, the rights issue of day 15 is not known
	cut := ApplyAdj(adjs, sc.bars, core.AdjFront, 14*adjTestDay, 0)
	if len(cut) != 5 || cut[4] != sc.bars[4] {
		t.Fatalf("cut bars = %d, newest raw: %v", len(cut), len(cut) > 0 && cut[len(cut)-1] == sc.bars[4])
	}
	anchor := line.At(14 * adjTestDay)
	if want := sc.bars[0].Close / anchor.Factor; !adjNear(cut[0].Close, want) {
		t.Fatalf("bar before the first ex-date = %v, want raw / F(anchor) = %v", cut[0].Close, want)
	}
	if want := sc.bars[0].Volume * anchor.Share; !adjNear(cut[0].Volume, want) {
		t.Fatalf("volume before the first ex-date = %v, want %v", cut[0].Volume, want)
	}
	// limit keeps the newest bars and anchors at the newest
	limited := ApplyAdj(adjs, sc.bars, core.AdjFront, 0, 3)
	if len(limited) != 3 || limited[2] != sc.bars[6] {
		t.Fatalf("limited bars = %+v", limited)
	}
	// bars only: no segments, an empty line, nothing to cut
	if got := ApplyAdj(nil, sc.bars, core.AdjFront, 0, 0); len(got) != len(sc.bars) || got[0] != sc.bars[0] {
		t.Fatal("bars without segments were changed")
	}
	if got := ApplyAdj(nil, sc.bars, core.AdjFront, 12*adjTestDay, 2); len(got) != 2 || got[1] != sc.bars[2] {
		t.Fatalf("bars without segments are still cut: %d", len(got))
	}
	if got := ApplyAdj(adjs, nil, core.AdjFront, 0, 0); len(got) != 0 {
		t.Fatal("no bars in, bars out")
	}
	// segments that start after the last bar do not adjust anything
	early := sc.bars[:1]
	if got := ApplyAdj(adjs, early, core.AdjFront, 0, 0); got[0] != early[0] {
		t.Fatalf("a bar before every ex-date was adjusted for future events: %+v", got[0])
	}
}

func TestGetAdjsReturnsSegmentsOfTheStoredLine(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjTestEnv(t, quest, 5)
		sc := adjScenarios()[3]
		if res, err := env.q.AppendAdjFactors(context.Background(), 7, sc.points); err != nil || len(res.Added) != 3 {
			t.Fatalf("append: %+v err=%v", res, err)
		}
		nowMS := 40 * adjTestDay
		q := env.at(nowMS, false)
		adjs, err := q.GetAdjs(7)
		if err != nil || len(adjs) != 3 {
			t.Fatalf("segments = %+v err=%v", adjs, err)
		}
		last := sc.points[2]
		for i, seg := range adjs {
			stop := nowMS
			if i+1 < len(adjs) {
				stop = sc.points[i+1].StartMS
			}
			p := sc.points[i]
			if seg.StartMS != p.StartMS || seg.StopMS != stop || seg.Instrument != nil || !adjNear(seg.Factor, p.Factor) || !adjNear(seg.Share, p.Share) {
				t.Fatalf("segment %d = %+v, want point %+v until %d", i, seg, p, stop)
			}
			// dynamic forward adjustment anchored at the runtime clock
			if !adjNear(seg.CumFactor, p.Factor/last.Factor) || !adjNear(seg.VolFactor, last.Share/p.Share) {
				t.Fatalf("segment %d ratios = %v / %v", i, seg.CumFactor, seg.VolFactor)
			}
		}
		// what the stored segments do to bars is what the line says
		pre := ApplyAdj(adjs, sc.bars, core.AdjFront, 0, 0)
		if pre[len(pre)-1] != sc.bars[len(sc.bars)-1] || !adjNear(pre[0].Close, sc.bars[0].Close/last.Factor) {
			t.Fatalf("stored segments: oldest %v newest raw %v", pre[0].Close, pre[len(pre)-1] == sc.bars[len(sc.bars)-1])
		}
		// the caller owns the slice: reordering it does not reach the cached line
		adjs[0], adjs[2] = adjs[2], adjs[0]
		again, err := q.GetAdjs(7)
		if err != nil || again[0].StartMS != sc.points[0].StartMS {
			t.Fatalf("a caller's reordering leaked into the next read: %+v err=%v", again, err)
		}
		if none, err := q.GetAdjs(8); err != nil || none != nil {
			t.Fatalf("instrument without factors: %+v err=%v", none, err)
		}
	})
}

// A continuous series is read contract by contract and joined with cumulative factors: the old contract's
// prices times F_old / F_new continue into the new contract.
func TestContinuousSeriesIsStitchedWithCumulativeFactors(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjTestEnv(t, quest, 5)
		ctx := context.Background()
		mk := func(sid int32, symbol string) *Instrument {
			ins := &Instrument{ID: sid, Scope: "test", Asset: banexg.AssetFuture, Kind: KindFuture, Symbol: symbol, Base: "AU", Quote: "CNY"}
			if err := env.catalog.CacheChecked(ins); err != nil {
				t.Fatal(err)
			}
			return env.catalog.BySID(sid)
		}
		c1, c2, c3 := mk(11, "AU2406"), mk(12, "AU2408"), mk(13, "AU2410")
		// Rolls on day 13 (closes 500 -> 510) and day 16 (closes 520 -> 494). The old tables held the ratios
		// between adjacent segments, new close / old close: 1, 1.02, 0.95.
		cum := CumulativeRollFactors(1, []float64{1, 510.0 / 500, 494.0 / 520})
		if _, err := env.q.AddAdjFactors(ctx, []AddAdjFactorsParams{
			{Sid: 100, SubID: 11, StartMs: 10 * adjTestDay, Factor: cum[0]},
			{Sid: 100, SubID: 12, StartMs: 13 * adjTestDay, Factor: cum[1]},
			{Sid: 100, SubID: 13, StartMs: 16 * adjTestDay, Factor: cum[2]},
		}); err != nil {
			t.Fatal(err)
		}
		q := env.at(30*adjTestDay, true)
		adjs, err := q.GetAdjs(100)
		if err != nil || len(adjs) != 3 || adjs[0].Instrument != c1 || adjs[1].Instrument != c2 || adjs[2].Instrument != c3 {
			t.Fatalf("segments = %+v err=%v", adjs, err)
		}
		// every contract has bars on all days: the read must take each one only inside its segment
		closes := map[int32][]float64{11: {498, 499, 500, 501, 502, 503, 504, 505}, 12: {508, 509, 510, 512, 515, 520, 521, 522},
			13: {480, 481, 482, 483, 488, 494, 495, 496}}
		var reads []int32
		read := func(ins *Instrument, tf string, _ []string, startMS, endMS int64, _ int, _, _ bool) ([]*DataSeries, *errs.Error) {
			reads = append(reads, ins.ID)
			var bars []*banexg.Kline
			for _, bar := range adjTestBars(10, closes[ins.ID]...) {
				if bar.Time >= startMS && bar.Time < endMS {
					bars = append(bars, bar)
				}
			}
			return KLinesToSeries(ins, tf, bars, nil, false, true), nil
		}
		target := &Instrument{ID: 100, Scope: "test", Asset: banexg.AssetFuture, Kind: KindFuture, Symbol: "AU888", Combined: true}
		rows, err := q.getAdjSeriesFieldsMode(adjs, "1d", nil, 10*adjTestDay, 18*adjTestDay, 0, false, false, read)
		if err != nil {
			t.Fatal(err)
		}
		rows = bindSeriesTarget(rows, target)
		wantRaw := []float64{498, 499, 500, 512, 515, 520, 495, 496}
		wantSeg := []*Instrument{c1, c1, c1, c2, c2, c2, c3, c3}
		if len(rows) != len(wantRaw) || len(reads) != 3 {
			t.Fatalf("stitched %d rows from reads %v", len(rows), reads)
		}
		for i, row := range rows {
			if c, _ := row.Values["close"].(float64); c != wantRaw[i] || row.Sid != 100 || row.Ins != target || row.Adj == nil || row.Adj.Instrument != wantSeg[i] {
				t.Fatalf("row %d: close=%v sid=%d adj=%+v, want raw close %v from %s", i, row.Values["close"], row.Sid, row.Adj, wantRaw[i], wantSeg[i].Symbol)
			}
		}
		bars, err_ := SeriesToKLines(rows, target)
		if err_ != nil {
			t.Fatal(err_)
		}
		pre := ApplyAdj(adjs, bars, core.AdjFront, 0, 0)
		// forward: the newest contract is raw, older contracts are scaled by the later roll ratios
		wantPre := []float64{498 * 1.02 * 0.95, 499 * 1.02 * 0.95, 500 * 1.02 * 0.95, 512 * 0.95, 515 * 0.95, 520 * 0.95, 495, 496}
		for i, bar := range pre {
			if !adjNear(bar.Close, wantPre[i]) || bar.Volume != bars[i].Volume {
				t.Fatalf("pre bar %d: close=%v volume=%v, want close %v and the raw volume", i, bar.Close, bar.Volume, wantPre[i])
			}
		}
		// no jump at a roll: the old contract's last close continues at the new contract's close of that day
		if !adjNear(pre[2].Close, 510*0.95) || !adjNear(pre[5].Close, 494) {
			t.Fatalf("roll days are not continuous: %v %v", pre[2].Close, pre[5].Close)
		}
		post := ApplyAdj(adjs, bars, core.AdjBehind, 0, 0)
		if post[0] != bars[0] || !adjNear(post[3].Close, 512/1.02) || !adjNear(post[7].Close, 496/1.02/0.95) {
			t.Fatalf("post bars = %v %v %v", post[0].Close, post[3].Close, post[7].Close)
		}
		// the same through the series path, with the anchor a consumer chooses
		line := factorLine(t, q, 100)
		adjusted := line.Adjust(rows, core.AdjFront, rows[len(rows)-1].TimeMS)
		for i, row := range adjusted {
			if c, _ := row.Values["close"].(float64); !adjNear(c, wantPre[i]) {
				t.Fatalf("series pre row %d close = %v, want %v", i, c, wantPre[i])
			}
		}
		// a newest-first read with a limit takes the newest contracts first
		reads = nil
		rows, err = q.getAdjSeriesFieldsMode(adjs, "1d", nil, 0, 18*adjTestDay, 3, false, true,
			func(ins *Instrument, tf string, fields []string, startMS, endMS int64, limit int, a, b bool) ([]*DataSeries, *errs.Error) {
				got, err := read(ins, tf, fields, startMS, endMS, limit, a, b)
				if len(got) > limit {
					got = got[len(got)-limit:]
				}
				return got, err
			})
		if err != nil || len(rows) != 3 || rows[0].Values["close"] != 520.0 || rows[2].Values["close"] != 496.0 || reads[0] != 13 {
			t.Fatalf("reverse read: rows=%d reads=%v err=%v", len(rows), reads, err)
		}
		if adjs[0].Instrument != c1 {
			t.Fatal("a reverse read left the segments reversed")
		}
	})
}
