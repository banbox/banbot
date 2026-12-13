package download

import (
	"context"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/adjust/adjusttest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func TestApplyAdjMathsInAllModes(t *testing.T) {
	for _, sc := range ormtest.AdjScenarios() {
		t.Run(sc.Name, func(t *testing.T) {
			line := orm.NewFactorLine(7, sc.Points)
			newest := sc.Bars[len(sc.Bars)-1]
			adjs := line.Segments(core.AdjNone, 0, newest.Time+ormtest.AdjTestDay)
			raw := make([]banexg.Kline, len(sc.Bars))
			for i, bar := range sc.Bars {
				raw[i] = *bar
			}
			check := func(mode int, price, volume func(at orm.AdjPoint) float64) {
				t.Helper()
				got := ApplyAdj(adjs, sc.Bars, mode, 0, 0)
				if len(got) != len(sc.Bars) {
					t.Fatalf("mode %d: %d bars, want %d", mode, len(got), len(sc.Bars))
				}
				for i, bar := range got {
					at := line.At(raw[i].Time)
					p, v := price(at), volume(at)
					if !ormtest.AdjNear(bar.Open, raw[i].Open*p) || !ormtest.AdjNear(bar.High, raw[i].High*p) || !ormtest.AdjNear(bar.Low, raw[i].Low*p) ||
						!ormtest.AdjNear(bar.Close, raw[i].Close*p) {
						t.Fatalf("mode %d bar %d: prices %+v, want raw %+v times %v", mode, i, bar, raw[i], p)
					}
					if !ormtest.AdjNear(bar.Volume, raw[i].Volume*v) || !ormtest.AdjNear(bar.BuyVolume, raw[i].BuyVolume*v) {
						t.Fatalf("mode %d bar %d: volumes %+v, want raw times %v", mode, i, bar, v)
					}
					if bar.Quote != raw[i].Quote || bar.Time != raw[i].Time {
						t.Fatalf("mode %d bar %d: turnover or time changed: %+v", mode, i, bar)
					}
					if *sc.Bars[i] != raw[i] {
						t.Fatalf("mode %d: input bar %d was modified", mode, i)
					}
				}
			}
			one := func(orm.AdjPoint) float64 { return 1 }
			end := line.At(newest.Time)
			check(core.AdjNone, one, one)
			check(core.AdjBehind, func(at orm.AdjPoint) float64 { return at.Factor }, func(at orm.AdjPoint) float64 { return 1 / at.Share })
			check(core.AdjFront, func(at orm.AdjPoint) float64 { return at.Factor / end.Factor },
				func(at orm.AdjPoint) float64 { return end.Share / at.Share })

			// none returns the input, pre leaves the newest bar raw (the same bar), post leaves the oldest raw
			if got := ApplyAdj(adjs, sc.Bars, core.AdjNone, 0, 0); &got[0] != &sc.Bars[0] {
				t.Fatal("mode none copied the bars")
			}
			pre := ApplyAdj(adjs, sc.Bars, core.AdjFront, 0, 0)
			if pre[len(pre)-1] != newest {
				t.Fatalf("pre-adjusted newest bar is not the raw bar: %+v", pre[len(pre)-1])
			}
			post := ApplyAdj(adjs, sc.Bars, core.AdjBehind, 0, 0)
			if post[0] != sc.Bars[0] {
				t.Fatalf("post-adjusted oldest bar is not the raw bar: %+v", post[0])
			}
			// Across every ex-date the adjusted close is continuous with the theoretical ex-price, which is
			// what makes the adjusted series comparable: close(before) * step ratio = raw close(before) / step.
			for i, p := range sc.Points {
				prevF := 1.0
				if i > 0 {
					prevF = sc.Points[i-1].Factor
				}
				var before *banexg.Kline
				var idx int
				for j, bar := range sc.Bars {
					if bar.Time < p.StartMS {
						before, idx = bar, j
					}
				}
				theoretical := before.Close * prevF / p.Factor // raw close before / step
				if want := theoretical * p.Factor / end.Factor; !ormtest.AdjNear(pre[idx].Close, want) {
					t.Fatalf("pre close before ex-date %d = %v, want the ex-price in today's terms %v", i, pre[idx].Close, want)
				}
				if want := before.Close * prevF; !ormtest.AdjNear(post[idx].Close, want) {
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
			rows := series.KLinesToSeries(&orm.Instrument{ID: 7, Symbol: "S"}, "1d", sc.Bars, nil, false, true)
			for _, mode := range []int{core.AdjFront, core.AdjBehind} {
				bars := ApplyAdj(adjs, sc.Bars, mode, 0, 0)
				for i, row := range line.Adjust(rows, mode, newest.Time) {
					closeVal, _ := row.Values["close"].(float64)
					volume, _ := row.Values["volume"].(float64)
					if !ormtest.AdjNear(closeVal, bars[i].Close) || !ormtest.AdjNear(volume, bars[i].Volume) {
						t.Fatalf("mode %d row %d: series close=%v volume=%v, klines close=%v volume=%v", mode, i,
							closeVal, volume, bars[i].Close, bars[i].Volume)
					}
				}
			}

			// A segment applies its own ratios: pre as built for an anchor, post from its cumulative factors.
			built := line.Segments(core.AdjFront, newest.Time, newest.Time+ormtest.AdjTestDay)
			for _, seg := range built {
				var in []*banexg.Kline
				for _, bar := range sc.Bars {
					if bar.Time >= seg.StartMS && bar.Time < seg.StopMS {
						in = append(in, bar)
					}
				}
				at := line.At(seg.StartMS)
				for i, bar := range seg.Apply(in, core.AdjFront) {
					if !ormtest.AdjNear(bar.Close, in[i].Close*at.Factor/end.Factor) || !ormtest.AdjNear(bar.Volume, in[i].Volume*end.Share/at.Share) {
						t.Fatalf("segment pre: %+v from %+v", bar, in[i])
					}
				}
				for i, bar := range seg.Apply(in, core.AdjBehind) {
					if !ormtest.AdjNear(bar.Close, in[i].Close*at.Factor) || !ormtest.AdjNear(bar.Volume, in[i].Volume/at.Share) {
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
	sc := ormtest.AdjScenarios()[0]
	adjs := orm.NewFactorLine(7, sc.Points).Segments(core.AdjNone, 0, 20*ormtest.AdjTestDay)
	pre := ApplyAdj(adjs, sc.Bars, core.AdjFront, 0, 0)
	// the last bar before the 2-for-1: half the price, twice the volume, the same value
	if before := pre[2]; !ormtest.AdjNear(before.Close, 10) || !ormtest.AdjNear(before.Volume, 2000) || !ormtest.AdjNear(before.Close*before.Volume, 20*1000) {
		t.Fatalf("pre-adjusted bar before the split = %+v", before)
	}
	post := ApplyAdj(adjs, sc.Bars, core.AdjBehind, 0, 0)
	if after := post[3]; !ormtest.AdjNear(after.Close, 20.2) || !ormtest.AdjNear(after.Volume, 500) {
		t.Fatalf("post-adjusted bar after the split = %+v", after)
	}
}

func TestApplyAdjAnchorsAtTheLastReturnedBar(t *testing.T) {
	sc := ormtest.AdjScenarios()[3]
	line := orm.NewFactorLine(7, sc.Points)
	adjs := line.Segments(core.AdjNone, 0, 30*ormtest.AdjTestDay)
	// cut at day 14: the anchor is the bar of day 14, the rights issue of day 15 is not known
	cut := ApplyAdj(adjs, sc.Bars, core.AdjFront, 14*ormtest.AdjTestDay, 0)
	if len(cut) != 5 || cut[4] != sc.Bars[4] {
		t.Fatalf("cut bars = %d, newest raw: %v", len(cut), len(cut) > 0 && cut[len(cut)-1] == sc.Bars[4])
	}
	anchor := line.At(14 * ormtest.AdjTestDay)
	if want := sc.Bars[0].Close / anchor.Factor; !ormtest.AdjNear(cut[0].Close, want) {
		t.Fatalf("bar before the first ex-date = %v, want raw / F(anchor) = %v", cut[0].Close, want)
	}
	if want := sc.Bars[0].Volume * anchor.Share; !ormtest.AdjNear(cut[0].Volume, want) {
		t.Fatalf("volume before the first ex-date = %v, want %v", cut[0].Volume, want)
	}
	// limit keeps the newest bars and anchors at the newest
	limited := ApplyAdj(adjs, sc.Bars, core.AdjFront, 0, 3)
	if len(limited) != 3 || limited[2] != sc.Bars[6] {
		t.Fatalf("limited bars = %+v", limited)
	}
	// bars only: no segments, an empty line, nothing to cut
	if got := ApplyAdj(nil, sc.Bars, core.AdjFront, 0, 0); len(got) != len(sc.Bars) || got[0] != sc.Bars[0] {
		t.Fatal("bars without segments were changed")
	}
	if got := ApplyAdj(nil, sc.Bars, core.AdjFront, 12*ormtest.AdjTestDay, 2); len(got) != 2 || got[1] != sc.Bars[2] {
		t.Fatalf("bars without segments are still cut: %d", len(got))
	}
	if got := ApplyAdj(adjs, nil, core.AdjFront, 0, 0); len(got) != 0 {
		t.Fatal("no bars in, bars out")
	}
	// segments that start after the last bar do not adjust anything
	early := sc.Bars[:1]
	if got := ApplyAdj(adjs, early, core.AdjFront, 0, 0); got[0] != early[0] {
		t.Fatalf("a bar before every ex-date was adjusted for future events: %+v", got[0])
	}
}

func TestGetAdjsReturnsSegmentsOfTheStoredLine(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := adjusttest.NewAdjTestEnv(t, quest, 5)
		sc := ormtest.AdjScenarios()[3]
		if res, err := adjust.On(env.Q).AppendAdjFactors(context.Background(), 7, sc.Points); err != nil || len(res.Added) != 3 {
			t.Fatalf("append: %+v err=%v", res, err)
		}
		nowMS := 40 * ormtest.AdjTestDay
		q := env.At(nowMS, false)
		adjs, err := On(q).GetAdjs(context.Background(), 7)
		if err != nil || len(adjs) != 3 {
			t.Fatalf("segments = %+v err=%v", adjs, err)
		}
		last := sc.Points[2]
		for i, seg := range adjs {
			stop := nowMS
			if i+1 < len(adjs) {
				stop = sc.Points[i+1].StartMS
			}
			p := sc.Points[i]
			if seg.StartMS != p.StartMS || seg.StopMS != stop || seg.Instrument != nil || !ormtest.AdjNear(seg.Factor, p.Factor) || !ormtest.AdjNear(seg.Share, p.Share) {
				t.Fatalf("segment %d = %+v, want point %+v until %d", i, seg, p, stop)
			}
			// dynamic forward adjustment anchored at the runtime clock
			if !ormtest.AdjNear(seg.CumFactor, p.Factor/last.Factor) || !ormtest.AdjNear(seg.VolFactor, last.Share/p.Share) {
				t.Fatalf("segment %d ratios = %v / %v", i, seg.CumFactor, seg.VolFactor)
			}
		}
		// what the stored segments do to bars is what the line says
		pre := ApplyAdj(adjs, sc.Bars, core.AdjFront, 0, 0)
		if pre[len(pre)-1] != sc.Bars[len(sc.Bars)-1] || !ormtest.AdjNear(pre[0].Close, sc.Bars[0].Close/last.Factor) {
			t.Fatalf("stored segments: oldest %v newest raw %v", pre[0].Close, pre[len(pre)-1] == sc.Bars[len(sc.Bars)-1])
		}
		// the caller owns the slice: reordering it does not reach the cached line
		adjs[0], adjs[2] = adjs[2], adjs[0]
		again, err := On(q).GetAdjs(context.Background(), 7)
		if err != nil || again[0].StartMS != sc.Points[0].StartMS {
			t.Fatalf("a caller's reordering leaked into the next read: %+v err=%v", again, err)
		}
		if none, err := On(q).GetAdjs(context.Background(), 8); err != nil || none != nil {
			t.Fatalf("instrument without factors: %+v err=%v", none, err)
		}
	})
}

// A continuous series is read contract by contract and joined with cumulative factors: the old contract's
// prices times F_old / F_new continue into the new contract.
func TestContinuousSeriesIsStitchedWithCumulativeFactors(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := adjusttest.NewAdjTestEnv(t, quest, 5)
		ctx := context.Background()
		mk := func(sid int32, symbol string) *orm.Instrument {
			ins := &orm.Instrument{ID: sid, Scope: "test", Asset: banexg.AssetFuture, Kind: orm.KindFuture, Symbol: symbol, Base: "AU", Quote: "CNY"}
			if err := env.Catalog.CacheChecked(ins); err != nil {
				t.Fatal(err)
			}
			return env.Catalog.BySID(sid)
		}
		c1, c2, c3 := mk(11, "AU2406"), mk(12, "AU2408"), mk(13, "AU2410")
		// Rolls on day 13 (closes 500 -> 510) and day 16 (closes 520 -> 494). The old tables held the ratios
		// between adjacent segments, new close / old close: 1, 1.02, 0.95.
		cum := adjust.CumulativeRollFactors(1, []float64{1, 510.0 / 500, 494.0 / 520})
		if _, err := adjust.On(env.Q).AddAdjFactors(ctx, []adjust.AddAdjFactorsParams{
			{Sid: 100, SubID: 11, StartMs: 10 * ormtest.AdjTestDay, Factor: cum[0]},
			{Sid: 100, SubID: 12, StartMs: 13 * ormtest.AdjTestDay, Factor: cum[1]},
			{Sid: 100, SubID: 13, StartMs: 16 * ormtest.AdjTestDay, Factor: cum[2]},
		}); err != nil {
			t.Fatal(err)
		}
		q := env.At(30*ormtest.AdjTestDay, true)
		adjs, err := On(q).GetAdjs(context.Background(), 100)
		if err != nil || len(adjs) != 3 || adjs[0].Instrument != c1 || adjs[1].Instrument != c2 || adjs[2].Instrument != c3 {
			t.Fatalf("segments = %+v err=%v", adjs, err)
		}
		// every contract has bars on all days: the read must take each one only inside its segment
		closes := map[int32][]float64{11: {498, 499, 500, 501, 502, 503, 504, 505}, 12: {508, 509, 510, 512, 515, 520, 521, 522},
			13: {480, 481, 482, 483, 488, 494, 495, 496}}
		var reads []int32
		read := func(_ context.Context, req series.ReadRequest, _ bool) ([]*orm.DataSeries, *errs.Error) {
			ins, tf, startMS, endMS := req.Ins, req.TimeFrame, req.StartMS, req.EndMS
			reads = append(reads, ins.ID)
			var bars []*banexg.Kline
			for _, bar := range ormtest.AdjTestBars(10, closes[ins.ID]...) {
				if bar.Time >= startMS && bar.Time < endMS {
					bars = append(bars, bar)
				}
			}
			return series.KLinesToSeries(ins, tf, bars, nil, false, true), nil
		}
		target := &orm.Instrument{ID: 100, Scope: "test", Asset: banexg.AssetFuture, Kind: orm.KindFuture, Symbol: "AU888", Combined: true}
		rows, err := series.On(q).GetAdjSeriesFieldsMode(context.Background(), adjs, "1d", nil, 10*ormtest.AdjTestDay, 18*ormtest.AdjTestDay, 0, false, false, read)
		if err != nil {
			t.Fatal(err)
		}
		rows = series.BindSeriesTarget(rows, target)
		wantRaw := []float64{498, 499, 500, 512, 515, 520, 495, 496}
		wantSeg := []*orm.Instrument{c1, c1, c1, c2, c2, c2, c3, c3}
		if len(rows) != len(wantRaw) || len(reads) != 3 {
			t.Fatalf("stitched %d rows from reads %v", len(rows), reads)
		}
		for i, row := range rows {
			if c, _ := row.Values["close"].(float64); c != wantRaw[i] || row.Sid != 100 || row.Ins != target || row.Adj == nil || row.Adj.Instrument != wantSeg[i] {
				t.Fatalf("row %d: close=%v sid=%d adj=%+v, want raw close %v from %s", i, row.Values["close"], row.Sid, row.Adj, wantRaw[i], wantSeg[i].Symbol)
			}
		}
		bars, err_ := series.SeriesToKLines(rows, target)
		if err_ != nil {
			t.Fatal(err_)
		}
		pre := ApplyAdj(adjs, bars, core.AdjFront, 0, 0)
		// forward: the newest contract is raw, older contracts are scaled by the later roll ratios
		wantPre := []float64{498 * 1.02 * 0.95, 499 * 1.02 * 0.95, 500 * 1.02 * 0.95, 512 * 0.95, 515 * 0.95, 520 * 0.95, 495, 496}
		for i, bar := range pre {
			if !ormtest.AdjNear(bar.Close, wantPre[i]) || bar.Volume != bars[i].Volume {
				t.Fatalf("pre bar %d: close=%v volume=%v, want close %v and the raw volume", i, bar.Close, bar.Volume, wantPre[i])
			}
		}
		// no jump at a roll: the old contract's last close continues at the new contract's close of that day
		if !ormtest.AdjNear(pre[2].Close, 510*0.95) || !ormtest.AdjNear(pre[5].Close, 494) {
			t.Fatalf("roll days are not continuous: %v %v", pre[2].Close, pre[5].Close)
		}
		post := ApplyAdj(adjs, bars, core.AdjBehind, 0, 0)
		if post[0] != bars[0] || !ormtest.AdjNear(post[3].Close, 512/1.02) || !ormtest.AdjNear(post[7].Close, 496/1.02/0.95) {
			t.Fatalf("post bars = %v %v %v", post[0].Close, post[3].Close, post[7].Close)
		}
		// the same through the series path, with the anchor a consumer chooses
		line := adjusttest.FactorLine(t, q, 100)
		adjusted := line.Adjust(rows, core.AdjFront, rows[len(rows)-1].TimeMS)
		for i, row := range adjusted {
			if c, _ := row.Values["close"].(float64); !ormtest.AdjNear(c, wantPre[i]) {
				t.Fatalf("series pre row %d close = %v, want %v", i, c, wantPre[i])
			}
		}
		// a newest-first read with a limit takes the newest contracts first
		reads = nil
		rows, err = series.On(q).GetAdjSeriesFieldsMode(context.Background(), adjs, "1d", nil, 0, 18*ormtest.AdjTestDay, 3, false, true,
			func(_ context.Context, req series.ReadRequest, b bool) ([]*orm.DataSeries, *errs.Error) {
				got, err := read(context.Background(), req, b)
				if len(got) > req.Limit {
					got = got[len(got)-req.Limit:]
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
