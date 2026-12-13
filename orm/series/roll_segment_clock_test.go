package series

import (
	"context"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

// A back-test reads a continuous series ahead of its simulated clock: the segment of the contract a roll point
// switches to starts after the clock, and its bars must still be returned (the clock only advances by delivering
// them). Segments ends the line at the clock, openEndedSegments lets the last segment run on.
func TestContinuousReadReachesPastTheClock(t *testing.T) {
	a, b := &orm.Instrument{ID: 11, Symbol: "ag2404"}, &orm.Instrument{ID: 12, Symbol: "ag2405"}
	line := orm.NewFactorLine(10, []orm.AdjPoint{
		{StartMS: 1_000, Factor: 1, Share: 1, SubID: a.ID, Ins: a},
		{StartMS: 5_000, Factor: 0.98, Share: 1, SubID: b.ID, Ins: b},
	})
	const clockMS, endMS = 3_000, 9_000 // the clock is before the roll point at 5,000
	read := func(adjs []*orm.AdjInfo) (contracts []int32, ranges [][2]int64) {
		q := &storage.Queries{}
		_, err := On(q).GetAdjSeriesFieldsMode(context.Background(), adjs, "1h", nil, 1_000, endMS, 0, false, false,
			func(_ context.Context, req ReadRequest, _ bool) ([]*orm.DataSeries, *errs.Error) {
				ins, start, stop := req.Ins, req.StartMS, req.EndMS
				if stop <= start { // an empty range reads nothing
					return nil, nil
				}
				contracts, ranges = append(contracts, ins.ID), append(ranges, [2]int64{start, stop})
				return []*orm.DataSeries{{Sid: ins.ID, TimeMS: start}}, nil
			})
		if err != nil {
			t.Fatal(err)
		}
		return contracts, ranges
	}
	// Segments alone ends the last segment at the clock: ag2405 is never read
	if got, _ := read(line.Segments(core.AdjFront, clockMS, clockMS)); len(got) != 1 || got[0] != a.ID {
		t.Fatalf("clock-bounded segments read contracts %v, want only ag2404 (the behaviour openEndedSegments corrects)", got)
	}
	got, ranges := read(openEndedSegments(line.Segments(core.AdjFront, clockMS, clockMS)))
	if len(got) != 2 || got[0] != a.ID || got[1] != b.ID {
		t.Fatalf("contracts read = %v, want ag2404 then ag2405", got)
	}
	if ranges[0] != [2]int64{1_000, 5_000} || ranges[1] != [2]int64{5_000, endMS} {
		t.Fatalf("read ranges = %v, want [1000 5000] and [5000 %d]: the caller's end bound limits the last segment", ranges, endMS)
	}
}
