package runner

import (
	"context"
	"strings"
	"testing"
	"time"

	fcore "github.com/banbox/banbot/factor/core"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
)

func TestLiveRejectsColdExecutionHistory(t *testing.T) {
	c := ArchiveConfig(t, false)
	c.Execution.HistoryPath = "cold-history"
	if live, err := NewLive(context.Background(), c, &LiveSink{}, func() int64 { return 100 }, nil); live != nil || err == nil || !strings.Contains(err.Error(), "only by simulated replay") {
		t.Fatalf("live cold history accepted: %v %v", live, err)
	}
}

func TestLiveWarmupBoundsSIDMajorHistoryAndNeverAdmitsHistoricalTargets(t *testing.T) {
	c := ArchiveConfig(t, false)
	c.Factor.Window = 2
	c.Manifest.Costs.FundingPolicy = "explicit-zero"
	clock := int64(1000000000)
	live, err := NewLive(context.Background(), c, &LiveSink{}, func() int64 { return clock }, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer live.Stop()
	input := live.Inputs()[0]
	limit := max(1, input.WarmupLength) + 1
	for bar := 1; bar <= limit; bar++ {
		at := int64(bar) * c.DecisionInterval
		err = live.Warmup(context.Background(), fstore.VersionRecord{Series: orm.DataSeries{Source: input.Source, TimeFrame: input.TimeFrame, Sid: 1, EndMS: at, Closed: true, IsWarmUp: true, Values: map[string]any{"close": float64(bar), "nullable": nil}}, EventTime: at, AvailableAt: at, IngestedAt: clock, Revision: 1, SourceVersion: "v1"})
		if err != nil {
			t.Fatal(err)
		}
	}
	key := fcore.StreamKey{SID: 1, Source: input.Source, TimeFrame: input.TimeFrame}
	if len(live.warmRows[key]) != limit || live.pending != nil || live.sequence != 0 {
		t.Fatal("warmup buffer/admission changed")
	}
	at := int64(limit+1) * c.DecisionInterval
	if err := live.Warmup(context.Background(), fstore.VersionRecord{Series: orm.DataSeries{Source: input.Source, TimeFrame: input.TimeFrame, Sid: 1, EndMS: at, Closed: true, Values: map[string]any{"close": 100.0}}, EventTime: at, AvailableAt: at, IngestedAt: clock, Revision: 1, SourceVersion: "v1"}); err == nil {
		t.Fatal("unbounded incomplete warmup accepted")
	}
}

func TestLiveWarmupReadinessRequiresCompleteDecisionSnapshots(t *testing.T) {
	for _, scenario := range []string{"complete", "missing-sid", "unaligned-events", "old-boundary", "too-few-grids"} {
		t.Run(scenario, func(t *testing.T) {
			c := ArchiveConfig(t, false)
			c.Factor.Window = 2
			c.Manifest.Costs.FundingPolicy = "explicit-zero"
			step := c.DecisionInterval
			clock := 3*step + 2
			sink := &LiveSink{}
			live, err := NewLive(context.Background(), c, sink, func() int64 { return clock }, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer live.Stop()
			input := live.Inputs()[0]
			if err := live.ValidateWarmup(clock); err == nil {
				t.Fatal("empty startup history reported ready")
			}
			for _, sid := range live.DataSIDs() {
				if scenario == "missing-sid" && sid == live.DataSIDs()[len(live.DataSIDs())-1] {
					continue
				}
				for bar := int64(1); bar <= 3; bar++ {
					if scenario == "old-boundary" && bar == 3 || scenario == "too-few-grids" && bar < 3 {
						continue
					}
					at := bar * step
					if scenario == "unaligned-events" {
						at++
					}
					if err := live.Warmup(context.Background(), fstore.VersionRecord{Series: orm.DataSeries{Source: input.Source, TimeFrame: input.TimeFrame, Sid: sid, EndMS: at, Closed: true, IsWarmUp: true, Values: map[string]any{"close": float64(bar) + float64(sid)}}, EventTime: at, AvailableAt: at, IngestedAt: clock, Revision: 1, SourceVersion: "v1"}); err != nil {
						t.Fatal(err)
					}
				}
			}
			err = live.ValidateWarmup(clock)
			if scenario == "complete" && err != nil {
				t.Fatal(err)
			}
			if scenario != "complete" && err == nil {
				t.Fatal("incomplete decision-grid history reported ready")
			}
			if live.pending != nil || live.sequence != 0 || len(sink.targets) != 0 {
				t.Fatal("readiness/warmup admitted historical targets")
			}
		})
	}
}

// The live engine follows the same decision grid as the replay: on a session calendar a daily bar closes at the
// session end, so startup history of closes at 15:00 Shanghai is a complete grid and a UTC grid rejects it.
func TestLiveWarmupFollowsSessionCalendarGrid(t *testing.T) {
	cal := aShareCal(t)
	grid := cal.Bind(86400000)
	label := grid.First(time.Date(2024, 2, 19, 0, 0, 0, 0, time.FixedZone("CST", 8*3600)).UnixMilli())
	var ends []int64
	for i := 0; i < 3; i++ {
		ends = append(ends, grid.BarEnd(label))
		label = grid.Next(label)
	}
	for _, bound := range []bool{true, false} {
		t.Run(map[bool]string{true: "calendar", false: "utc"}[bound], func(t *testing.T) {
			c := ArchiveConfig(t, false)
			c.Factor.Window = 2
			c.Factor.TimeFrame = "1d"
			c.DecisionInterval = 86400000
			c.Manifest.Costs.FundingPolicy = "explicit-zero"
			if bound {
				c.GridCalendar, c.GridCalendarID = cal, "cal"
			}
			clock := ends[2] + 2
			live, err := NewLive(context.Background(), c, &LiveSink{}, func() int64 { return clock }, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer live.Stop()
			input := live.Inputs()[0]
			if input.TimeFrame != "1d" {
				t.Fatalf("timeframe %s", input.TimeFrame)
			}
			for _, sid := range live.DataSIDs() {
				for i, at := range ends {
					row := fstore.VersionRecord{Series: orm.DataSeries{Source: input.Source, TimeFrame: input.TimeFrame, Sid: sid, EndMS: at, Closed: true, IsWarmUp: true, Values: map[string]any{"close": float64(i+1) + float64(sid)}}, EventTime: at, AvailableAt: at, IngestedAt: clock, Revision: 1, SourceVersion: "v1"}
					if err := live.Warmup(context.Background(), row); err != nil {
						t.Fatal(err)
					}
				}
			}
			err = live.ValidateWarmup(clock)
			if bound && err != nil {
				t.Fatalf("session closes are the decision grid: %v", err)
			}
			if !bound && err == nil {
				t.Fatal("bars ending off the UTC grid were accepted as decision grids")
			}
		})
	}
}
