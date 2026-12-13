package series

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage/storagetest"

	utils2 "github.com/banbox/banexg/utils"
)

func TestAggregatedTimeframeProjectionMatchesFullRead(t *testing.T) {
	hours := ormtest.AggFakeHours(ormtest.AggT0, 24*30)
	for _, quest := range []bool{true, false} {
		for _, tf := range []string{"30m", "2h", "4h", "8h", "12h", "3d"} {
			if tf == "30m" {
				continue // sub-hour needs bar_crypto_15m rows; covered by ValidateKlineTimeframe
			}
			t.Run(fmt.Sprintf("quest=%v/%s", quest, tf), func(t *testing.T) {
				q, exs, _ := storagetest.AggQueries(t, quest, hours)
				tfMS := int64(utils2.TFToSecs(tf)) * 1000
				endMS := ormtest.AggT0 + 30*ormtest.AggDayMS
				full, err := On(q).Read(context.Background(), ReadRequest{Ins: exs, TimeFrame: tf, Fields: nil, StartMS: ormtest.AggT0, EndMS: endMS, Limit: 0, WithUnfinished: false})
				if err != nil {
					t.Fatal(err)
				}
				closeOnly, err := On(q).Read(context.Background(), ReadRequest{Ins: exs, TimeFrame: tf, Fields: []string{"close"}, StartMS: ormtest.AggT0, EndMS: endMS, Limit: 0, WithUnfinished: false})
				if err != nil {
					t.Fatalf("projected aggregated read failed (the original 'series event missing field open'): %v", err)
				}
				if len(full) == 0 || len(full) != len(closeOnly) {
					t.Fatalf("full=%d projected=%d bars", len(full), len(closeOnly))
				}
				for i := range full {
					if full[i].TimeMS != closeOnly[i].TimeMS || full[i].EndMS != closeOnly[i].EndMS {
						t.Fatalf("bar %d time mismatch", i)
					}
					if full[i].EndMS != full[i].TimeMS+tfMS || full[i].TimeFrame != tf || !full[i].Closed {
						t.Fatalf("bar %d metadata: %+v", i, full[i])
					}
					if ormtest.AggVal(t, full[i], "close") != ormtest.AggVal(t, closeOnly[i], "close") {
						t.Fatalf("bar %d close differs between projections", i)
					}
					if len(closeOnly[i].Values) != 1 {
						t.Fatalf("projection leaked helper columns: %v", closeOnly[i].Values)
					}
				}
				// hand-built reference: complete buckets, UTC aligned (3d origin 1970-01-02)
				want := ormtest.AggExpected(hours, tfMS, ormtest.AggT0, endMS)
				if len(want) != len(full) {
					t.Fatalf("bars=%d want %d", len(full), len(want))
				}
				for i, w := range want {
					row := full[i]
					if float64(row.TimeMS) != w["time"] {
						t.Fatalf("bar %d start=%d want %v", i, row.TimeMS, w["time"])
					}
					for _, f := range []string{"open", "high", "low", "close", "volume"} {
						if got := ormtest.AggVal(t, row, f); math.Abs(got-w[f]) > 1e-9 {
							t.Fatalf("bar %d %s=%v want %v", i, f, got, w[f])
						}
					}
					if tf == "3d" {
						if (row.TimeMS-ormtest.AggDayMS)%(3*ormtest.AggDayMS) != 0 {
							t.Fatalf("3d bar %d not anchored at 1970-01-02: %d", i, row.TimeMS)
						}
					} else if row.TimeMS%tfMS != 0 {
						t.Fatalf("%s bar %d not UTC aligned: %d", tf, i, row.TimeMS)
					}
				}
			})
		}
	}
}

func TestAggregatedTimeframeMatchesIncrementalResample(t *testing.T) {
	// The time-series feeder resamples 1h rows incrementally (prev chain); the
	// closed bars must equal the portfolio read.
	hours := ormtest.AggFakeHours(ormtest.AggT0, 24*20)
	q, exs, _ := storagetest.AggQueries(t, false, hours)
	endMS := ormtest.AggT0 + 20*ormtest.AggDayMS
	for _, tf := range []string{"4h", "8h", "3d"} {
		tfMS := int64(utils2.TFToSecs(tf)) * 1000
		read, err := On(q).Read(context.Background(), ReadRequest{Ins: exs, TimeFrame: tf, Fields: []string{"close"}, StartMS: ormtest.AggT0, EndMS: endMS, Limit: 0, WithUnfinished: false})
		if err != nil {
			t.Fatal(err)
		}
		all, err := On(q).Read(context.Background(), ReadRequest{Ins: exs, TimeFrame: "1h", Fields: nil, StartMS: ormtest.AggT0, EndMS: endMS, Limit: 0, WithUnfinished: false})
		if err != nil {
			t.Fatal(err)
		}
		var prev []*orm.DataSeries
		for _, row := range all {
			next, _, err := orm.ResampleDataSeries(exs, tf, []*orm.DataSeries{row}, prev, tfMS, 0, ormtest.AggHourMS, nil, false)
			if err != nil {
				t.Fatal(err)
			}
			prev = next
		}
		// the last bar of the chain is the open (or just closed) one; compare closed bars
		got := prev
		if len(got) < len(read) {
			t.Fatalf("%s: incremental %d < read %d", tf, len(got), len(read))
		}
		for i, row := range read {
			if got[i].TimeMS != row.TimeMS || ormtest.AggVal(t, got[i], "close") != ormtest.AggVal(t, row, "close") {
				t.Fatalf("%s bar %d: incremental (%d,%v) vs read (%d,%v)", tf, i, got[i].TimeMS, got[i].Values["close"], row.TimeMS, row.Values["close"])
			}
		}
	}
}

func TestAggregatedTimeframePagesConcatenateToFullRead(t *testing.T) {
	hours := ormtest.AggFakeHours(ormtest.AggT0, 24*60)
	// punch holes so pages end mid-bucket
	hours = append(hours[:50:50], hours[53:]...)
	hours = append(hours[:300:300], hours[301:]...)
	endMS := ormtest.AggT0 + 60*ormtest.AggDayMS
	for _, quest := range []bool{true, false} {
		for _, tf := range []string{"4h", "8h", "3d"} {
			q, exs, _ := storagetest.AggQueries(t, quest, hours)
			full, err := On(q).Read(context.Background(), ReadRequest{Ins: exs, TimeFrame: tf, Fields: []string{"close"}, StartMS: ormtest.AggT0, EndMS: endMS, Limit: 0, WithUnfinished: false})
			if err != nil {
				t.Fatal(err)
			}
			for _, limit := range []int{1, 3, 7, 50} {
				var paged []*orm.DataSeries
				offset := ormtest.AggT0
				for guard := 0; guard < 1000; guard++ {
					rows, err := On(q).Read(context.Background(), ReadRequest{Ins: exs, TimeFrame: tf, Fields: []string{"close"}, StartMS: offset, EndMS: endMS, Limit: limit, WithUnfinished: false})
					if err != nil {
						t.Fatal(err)
					}
					if len(rows) == 0 {
						break
					}
					if len(rows) > limit {
						t.Fatalf("page exceeded limit: %d > %d", len(rows), limit)
					}
					paged = append(paged, rows...)
					offset = rows[len(rows)-1].TimeMS + 1
				}
				if len(paged) != len(full) {
					t.Fatalf("quest=%v %s limit=%d: paged %d bars, full %d", quest, tf, limit, len(paged), len(full))
				}
				for i := range full {
					if paged[i].TimeMS != full[i].TimeMS || ormtest.AggVal(t, paged[i], "close") != ormtest.AggVal(t, full[i], "close") {
						t.Fatalf("quest=%v %s limit=%d: bar %d differs (%d vs %d)", quest, tf, limit, i, paged[i].TimeMS, full[i].TimeMS)
					}
				}
			}
		}
	}
}

func TestAggregatedTimeframeIncompleteBuckets(t *testing.T) {
	hours := ormtest.AggFakeHours(ormtest.AggT0, 24*9)
	// trailing partial bucket: the last 4h bucket only has 2 of its 4 hours -> dropped
	hours = hours[:len(hours)-2]
	q, exs, _ := storagetest.AggQueries(t, false, hours)
	endMS := ormtest.AggT0 + 9*ormtest.AggDayMS
	rows, err := On(q).Read(context.Background(), ReadRequest{Ins: exs, TimeFrame: "4h", Fields: []string{"close"}, StartMS: ormtest.AggT0, EndMS: endMS, Limit: 0, WithUnfinished: false})
	if err != nil {
		t.Fatal(err)
	}
	wantBars := (24*9 - 4) / 4
	if len(rows) != wantBars {
		t.Fatalf("4h bars=%d want %d (trailing partial bucket must not be emitted)", len(rows), wantBars)
	}
	if last := rows[len(rows)-1]; last.EndMS > hours[len(hours)-1].TimeMS+ormtest.AggHourMS {
		t.Fatalf("last bar %d ends after the last source row: lookahead", last.EndMS)
	}
	// the 3d bucket not fully covered by the data is not emitted either
	rows, err = On(q).Read(context.Background(), ReadRequest{Ins: exs, TimeFrame: "3d", Fields: []string{"close"}, StartMS: ormtest.AggT0, EndMS: endMS, Limit: 0, WithUnfinished: false})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("3d bars=%d want 2 (third bucket is incomplete)", len(rows))
	}
}

func TestAggregatedTimeframeHasNoLookahead(t *testing.T) {
	hours := ormtest.AggFakeHours(ormtest.AggT0, 24*12)
	q, exs, _ := storagetest.AggQueries(t, false, hours)
	endMS := ormtest.AggT0 + 12*ormtest.AggDayMS
	for _, tf := range []string{"4h", "8h", "3d"} {
		base, err := On(q).Read(context.Background(), ReadRequest{Ins: exs, TimeFrame: tf, Fields: []string{"close", "high"}, StartMS: ormtest.AggT0, EndMS: endMS, Limit: 0, WithUnfinished: false})
		if err != nil {
			t.Fatal(err)
		}
		cut := base[len(base)/2].EndMS // decision time of a middle bar
		altered := append([]ormtest.AggFakeBar(nil), hours...)
		for i := range altered {
			if altered[i].TimeMS >= cut { // rewrite everything the bar could not have seen yet
				altered[i].Close, altered[i].High, altered[i].Low, altered[i].Open, altered[i].Volume = 1, 2, 0.5, 1, 99
			}
		}
		q2, exs2, _ := storagetest.AggQueries(t, false, altered)
		again, err := On(q2).Read(context.Background(), ReadRequest{Ins: exs2, TimeFrame: tf, Fields: []string{"close", "high"}, StartMS: ormtest.AggT0, EndMS: endMS, Limit: 0, WithUnfinished: false})
		if err != nil {
			t.Fatal(err)
		}
		for i := range base {
			if base[i].EndMS > cut {
				break
			}
			if again[i].TimeMS != base[i].TimeMS || ormtest.AggVal(t, again[i], "close") != ormtest.AggVal(t, base[i], "close") || ormtest.AggVal(t, again[i], "high") != ormtest.AggVal(t, base[i], "high") {
				t.Fatalf("%s: bar %d (end %d <= cut %d) changed when only later data changed", tf, i, base[i].EndMS, cut)
			}
		}
	}
}

func TestAggregatedTimeframeBatchProjection(t *testing.T) {
	hours := ormtest.AggFakeHours(ormtest.AggT0, 24*10)
	q, exs, _ := storagetest.AggQueries(t, false, hours)
	endMS := ormtest.AggT0 + 10*ormtest.AggDayMS
	want, err := On(q).Read(context.Background(), ReadRequest{Ins: exs, TimeFrame: "8h", Fields: []string{"close"}, StartMS: ormtest.AggT0, EndMS: endMS, Limit: 0, WithUnfinished: false})
	if err != nil {
		t.Fatal(err)
	}
	var got []*orm.DataSeries
	err = On(q).querySeriesBatchFieldsRaw(context.Background(), map[int32]*orm.Instrument{exs.ID: exs}, "8h", []string{"close"}, ormtest.AggT0, endMS, 0,
		func(_ int32, rows []*orm.DataSeries) { got = rows })
	if err != nil {
		t.Fatalf("batch aggregated read: %v", err)
	}
	if len(got) != len(want) || len(got[0].Values) != 1 {
		t.Fatalf("batch rows=%d want %d values=%v", len(got), len(want), got[0].Values)
	}
	for i := range want {
		if got[i].TimeMS != want[i].TimeMS || ormtest.AggVal(t, got[i], "close") != ormtest.AggVal(t, want[i], "close") {
			t.Fatalf("batch bar %d differs", i)
		}
	}
}

func TestStoredTimeframeReadIsNotWidened(t *testing.T) {
	// stored timeframes keep returning exactly the requested projection from the table itself
	hours := ormtest.AggFakeHours(ormtest.AggT0, 48)
	q, exs, db := storagetest.AggQueries(t, false, hours)
	rows, err := On(q).Read(context.Background(), ReadRequest{Ins: exs, TimeFrame: "1h", Fields: []string{"close"}, StartMS: ormtest.AggT0, EndMS: ormtest.AggT0 + 48*ormtest.AggHourMS, Limit: 0, WithUnfinished: false})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 48 || len(rows[0].Values) != 1 || db.Calls != 1 {
		t.Fatalf("stored read rows=%d values=%v calls=%d", len(rows), rows[0].Values, db.Calls)
	}
}

func TestValidateKlineTimeframe(t *testing.T) {
	for _, tf := range []string{"1m", "5m", "15m", "1h", "1d", "30m", "2h", "4h", "8h", "12h", "3d", "1w"} {
		if err := ValidateKlineTimeframe(tf); err != nil {
			t.Errorf("%s should be supported: %v", tf, err)
		}
	}
	for _, tf := range []string{"", "abc", "30s", "90s", "0h"} {
		err := ValidateKlineTimeframe(tf)
		if err == nil {
			t.Errorf("%q should be rejected", tf)
			continue
		}
		if tf == "30s" || tf == "90s" {
			if !strings.Contains(err.Error(), "1m, 5m, 15m, 1h, 1d") {
				t.Errorf("%q error must list the stored set: %v", tf, err)
			}
		}
	}
	if !orm.IsStoredKlineTimeframe("1h") || orm.IsStoredKlineTimeframe("4h") {
		t.Fatal("IsStoredKlineTimeframe")
	}
}

func TestAggregatedWarmupCoversRequestedBars(t *testing.T) {
	// SubscriptionWarmupStart = anchor - N*tf; the aggregated reader aligns the
	// start up to a bucket boundary, so N complete buckets precede the first
	// in-range bucket even when the anchor is not bucket aligned (e.g. 3d).
	hours := ormtest.AggFakeHours(ormtest.AggT0, 24*60)
	q, exs, _ := storagetest.AggQueries(t, false, hours)
	anchor := ormtest.AggT0 + 20*ormtest.AggDayMS + 5*ormtest.AggHourMS // unaligned for 3d and 4h
	for _, tf := range []string{"4h", "8h", "3d"} {
		tfMS := int64(utils2.TFToSecs(tf)) * 1000
		const warm = 5
		start, err := orm.SubscriptionWarmupStart(orm.Subscription{Source: orm.SeriesSourceKline, TimeFrame: tf, Ins: exs, WarmupNum: warm}, anchor)
		if err != nil {
			t.Fatal(err)
		}
		rows, readErr := On(q).Read(context.Background(), ReadRequest{Ins: exs, TimeFrame: tf, Fields: []string{"close"}, StartMS: start, EndMS: anchor + 10*ormtest.AggDayMS, Limit: 0, WithUnfinished: false})
		if readErr != nil {
			t.Fatal(readErr)
		}
		before := 0
		for _, r := range rows {
			if r.TimeMS < anchor && r.EndMS <= anchor+tfMS { // buckets starting before the anchor
				before++
			}
		}
		firstInRange := int64(-1)
		for _, r := range rows {
			if r.TimeMS >= anchor {
				firstInRange = r.TimeMS
				break
			}
		}
		if firstInRange < 0 || before != warm {
			t.Fatalf("%s: %d bars start before the anchor, want %d (first in-range %d)", tf, before, warm, firstInRange)
		}
	}
}
