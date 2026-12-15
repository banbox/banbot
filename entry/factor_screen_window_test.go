package entry

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/banbox/banbot/internal/testenv/factorfx"
)

const dayMS = 24 * hourMS

// windowStartMS is 2024-03-01T00:00:00Z, a UTC midnight.
var windowStartMS = time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC).UnixMilli()

// barsFixture is a factor archive of 80 days of bars of tf (one per decision period) with a screen funnel.
func barsFixture(t *testing.T, tf string, step int64) string {
	t.Helper()
	return factorfx.BarsYAMLFixture(t, factorfx.BarsFixture{TimeFrame: tf, StepMS: step, StartMS: windowStartMS, Bars: int(80 * dayMS / step)})
}

// The default start of the preview replay is a decision period boundary of the policy's own timeframe: a day for a
// daily policy, an hour for an hourly one, whatever minute the as-of time falls on.
func TestScreenDefaultStartIsAlignedToTheDecisionPeriod(t *testing.T) {
	asOf := windowStartMS + 70*dayMS + 7*hourMS + 13*60_000
	for _, tc := range []struct {
		tf   string
		step int64
	}{{"1d", dayMS}, {"1h", hourMS}} {
		path := barsFixture(t, tc.tf, tc.step)
		timing, err := (factorSession{}).timing(screenProcess(path))
		if err != nil {
			t.Fatal(err)
		}
		if timing.Grid.Interval() != tc.step {
			t.Fatalf("%s: grid interval %d", tc.tf, timing.Grid.Interval())
		}
		start := timing.alignedStart(asOf - timing.LeadMS - DefaultScreenLookbackDays*dayMS)
		if start%tc.step != 0 || start > asOf-timing.LeadMS-DefaultScreenLookbackDays*dayMS || asOf-timing.LeadMS-DefaultScreenLookbackDays*dayMS-start >= tc.step {
			t.Fatalf("%s: aligned start %d is not the period boundary at or before the raw start", tc.tf, start)
		}
		got, err := QueryScreen(context.Background(), screenProcess(path), ScreenRequest{AsOf: rfc3339(asOf)})
		if err != nil || got.DecisionTimeMS != asOf/tc.step*tc.step {
			t.Fatalf("%s: default start: %+v %v", tc.tf, got, err)
		}
	}
}

// A replay with no decision names the reason and the earliest usable start, aligned to the decision period.
func TestScreenNoDecisionNamesTheEarliestStart(t *testing.T) {
	path := barsFixture(t, "1d", dayMS)
	timing, err := (factorSession{}).timing(screenProcess(path))
	if err != nil {
		t.Fatal(err)
	}
	// the first decision of the archive is a day after its first bar opens: an earlier as-of time has none
	asOf := windowStartMS + 6*hourMS
	from := windowStartMS - 5*dayMS - 3*hourMS
	_, err = QueryScreen(context.Background(), screenProcess(path), ScreenRequest{AsOf: rfc3339(asOf), From: rfc3339(from)})
	var nd *NoDecisionError
	if !errors.Is(err, ErrNoDecision) || !errors.As(err, &nd) {
		t.Fatalf("before the first decision: %v", err)
	}
	if nd.Reason != NoDecisionFromNotAligned || nd.IntervalMS != dayMS || nd.AsOfMS != asOf || nd.FromMS != from {
		t.Fatalf("%+v", nd)
	}
	if want := timing.alignedStart(min(from, asOf-timing.LeadMS)); nd.EarliestFromMS != want || nd.EarliestFromMS%dayMS != 0 {
		t.Fatalf("earliest start %d for from %d", nd.EarliestFromMS, from)
	}
	// the reason tells the cases apart; the start is always a period boundary at or before the given start and the
	// as-of time minus the warm-up lead
	for name, tc := range map[string]struct {
		from, wantEarliest int64
		reason             string
	}{
		"start after the as-of time": {asOf + dayMS, timing.alignedStart(asOf - timing.LeadMS), NoDecisionFromAfterAsOf},
		"unaligned start":            {asOf - 3*hourMS - 30*dayMS, timing.alignedStart(asOf - 3*hourMS - 30*dayMS), NoDecisionFromNotAligned},
		"aligned start":              {windowStartMS, timing.alignedStart(asOf - timing.LeadMS), NoDecisionWindowHasNoData},
	} {
		got := noDecision(timing, asOf, tc.from)
		if got.Reason != tc.reason || got.EarliestFromMS != tc.wantEarliest || got.EarliestFromMS%dayMS != 0 || got.EarliestFromMS > tc.from {
			t.Fatalf("%s: %+v want earliest %d", name, got, tc.wantEarliest)
		}
	}
}
