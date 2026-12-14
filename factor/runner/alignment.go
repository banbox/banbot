package runner

import (
	"fmt"
	"slices"
	"sort"
	"time"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banexg/utils"
)

const maxGridSamples = 5

// alignmentTally audits the decision grid against the data. A decision round requires the bar that ends at the grid
// time from every stream; a stream whose newest visible row is a closed bar that ends OFF its timeframe's grid
// (a daily bar of a session market read on a UTC grid, an instrument whose calendar did not resolve, a stream of
// another calendar) can never satisfy it, in any round: that is a misalignment, as opposed to a gap (a row on the
// grid that is merely older). Over the decisions after the warm-up it counts the required rows and the misaligned
// ones; without it such a run decides on a fraction of its data or on none and says nothing about it.
type alignmentTally struct {
	required   int
	misaligned int
	samples    []research.GridSample
	byStream   map[[2]string]int
	clocks     map[string]fcore.GridClock
}

// streamClock is the grid of the bars of one timeframe on the run's calendar: where a stream of that timeframe
// ends its bars. ok is false for a timeframe that is not periodic (event streams).
func (a *alignmentTally) streamClock(rt *replayRun, timeframe string) (fcore.GridClock, bool) {
	if clock, ok := a.clocks[timeframe]; ok {
		return clock, clock.Interval() > 0
	}
	if a.clocks == nil {
		a.clocks = map[string]fcore.GridClock{}
	}
	secs, err := utils.TFToSecSafe(timeframe)
	if err != nil || secs <= 0 {
		a.clocks[timeframe] = fcore.GridClock{}
		return fcore.GridClock{}, false
	}
	c := rt.c
	c.DecisionInterval = int64(secs) * 1000
	clock := c.gridClock(0)
	a.clocks[timeframe] = clock
	return clock, true
}

// note records the rows an incomplete snapshot rejected because their bar ends off the grid.
func (a *alignmentTally) note(rt *replayRun, status fcore.SnapshotStatus, grid int64) {
	for _, row := range status.InvalidRows {
		if !row.Closed || row.Found <= 0 {
			continue
		}
		clock, ok := a.streamClock(rt, row.TimeFrame)
		if !ok || clock.IsGrid(row.Found) {
			continue
		}
		a.misaligned++
		key := [2]string{row.Source, row.TimeFrame}
		if a.byStream == nil {
			a.byStream = map[[2]string]int{}
		}
		a.byStream[key]++
		if len(a.samples) < maxGridSamples {
			offset := int64(0)
			if floor, ok := clock.Floor(row.Found); ok {
				offset = row.Found - floor
			}
			a.samples = append(a.samples, research.GridSample{SID: row.SID, Symbol: rt.c.Snapshot.SIDMap[row.SID], Source: row.Source,
				Timeframe: row.TimeFrame, FoundEnd: row.Found, OffsetMS: offset, NextGrid: clock.Next(row.Found)})
		}
	}
}

func clockOfDay(ms int64) string { return time.UnixMilli(ms).UTC().Format("15:04:05") + " UTC" }

// alignmentIssues turns the tally into the run's issue: an error when at least GridMisalignErrorShare of the
// rows were misaligned, a warning for any smaller share.
func (rt *replayRun) alignmentIssues() []research.Issue {
	a := &rt.align
	if a.misaligned == 0 {
		return nil
	}
	share := float64(a.misaligned) / float64(a.required)
	severity, code := research.IssueWarning, research.IssueGridPartlyMisaligned
	if share >= research.GridMisalignErrorShare {
		severity, code = research.IssueError, research.IssueGridMisaligned
	}
	calendarID := rt.c.GridCalendarID
	if calendarID == "" {
		calendarID = "24x7"
	}
	first := a.samples[0]
	grid := &research.GridIssue{Timeframe: first.Timeframe, Calendar: calendarID, RequiredRows: a.required, MisalignedRows: a.misaligned,
		Share: share, Threshold: research.GridMisalignErrorShare, Samples: slices.Clone(a.samples),
		ExpectedPhase: clockOfDay(first.NextGrid), FoundPhase: clockOfDay(first.FoundEnd), FoundOffsetMS: first.OffsetMS}
	for key, n := range a.byStream {
		grid.Streams = append(grid.Streams, research.GridStreams{Source: key[0], Timeframe: key[1], MisalignedRows: n})
	}
	sort.Slice(grid.Streams, func(i, j int) bool {
		x, y := grid.Streams[i], grid.Streams[j]
		return x.Source < y.Source || x.Source == y.Source && x.Timeframe < y.Timeframe
	})
	message := fmt.Sprintf("%d of %d closed %s bars (%.1f%%) end off the decision grid of calendar %s, so no decision can read them: the grid ends a bar at %s (next at %s) but %s %s bar of sid %d ends at %s, %dms after the last grid time. "+
		"Bars carry the labels of their market's calendar (a daily bar of a session market is labelled with the local midnight of its trading day and ends at the session close; around the clock it is the UTC midnight): "+
		"check the instrument's calendar_id (an unresolved calendar falls back to UTC), the run window start and read streams of another calendar with asof",
		a.misaligned, a.required, first.Timeframe, 100*share, calendarID, grid.ExpectedPhase, time.UnixMilli(first.NextGrid).UTC().Format(time.RFC3339),
		first.Source, first.Timeframe, first.SID, grid.FoundPhase, first.OffsetMS)
	return []research.Issue{{Severity: severity, Code: code, Path: "run_timeframes", StrategyID: rt.c.StrategyID, Message: message, Grid: grid}}
}
