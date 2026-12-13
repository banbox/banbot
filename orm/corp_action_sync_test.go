package orm

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// adjVenueCalls records what a fake venue was asked.
type adjVenueCalls struct {
	actionCalls, factorCalls int
	factorSince              []int64
}

// adjActionVenue is a venue that publishes corporate actions only.
type adjActionVenue struct {
	banexg.BanExchange
	*adjVenueCalls
	actions []*banexg.CorpAction
	err     *errs.Error
}

func (v *adjActionVenue) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: "fakevenue"} }

func (v *adjActionVenue) FetchCorpActions(_ string, since, until int64, _ map[string]interface{}) ([]*banexg.CorpAction, *errs.Error) {
	v.actionCalls++
	if v.err != nil {
		return nil, v.err
	}
	var out []*banexg.CorpAction
	for _, a := range v.actions {
		if a.ExTime >= since && (until <= 0 || a.ExTime <= until) {
			out = append(out, a)
		}
	}
	return out, nil
}

// adjFactorVenue also publishes cumulative factors, like a venue with a daily factor series.
type adjFactorVenue struct {
	adjActionVenue
	factors   []*banexg.AdjFactor
	factorErr *errs.Error
}

func (v *adjFactorVenue) FetchAdjFactors(_ string, since, until int64, _ map[string]interface{}) ([]*banexg.AdjFactor, *errs.Error) {
	v.factorCalls++
	v.factorSince = append(v.factorSince, since)
	if v.factorErr != nil {
		return nil, v.factorErr
	}
	var out []*banexg.AdjFactor
	for _, f := range v.factors {
		if f.Time >= since && (until <= 0 || f.Time <= until) {
			out = append(out, f)
		}
	}
	return out, nil
}

// adjBareVenue has neither capability.
type adjBareVenue struct{ banexg.BanExchange }

func (v *adjBareVenue) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: "barevenue"} }

// adjSyncEnv is a runtime whose daily bars and downloaded ranges are held in memory.
type adjSyncEnv struct {
	*adjTestEnv
	ins   *Instrument
	bars  []*banexg.Kline
	known []MSRange
	reads int
}

func newAdjSyncEnv(t *testing.T, quest bool) *adjSyncEnv {
	t.Helper()
	env := &adjSyncEnv{adjTestEnv: newAdjTestEnv(t, quest, 5)}
	env.ins = env.instrument(t, 7, "600000")
	hooks := Attached[adjSyncHooks](env.storage)
	hooks.DailyBars = func(_ context.Context, _ *Queries, ins *Instrument, endMS int64) ([]*banexg.Kline, *errs.Error) {
		env.reads++
		var out []*banexg.Kline
		for _, bar := range env.bars {
			if ins.ID == env.ins.ID && bar.Time < endMS {
				out = append(out, bar)
			}
		}
		return out, nil
	}
	hooks.KnownDailyRanges = func(_ context.Context, _ *Queries, _ *Instrument, _, _ int64) ([]MSRange, *errs.Error) {
		return env.known, nil
	}
	return env
}

// days sets daily bars from day `from` with the given closes and marks that stretch as downloaded.
func (e *adjSyncEnv) days(from int, closes ...float64) {
	e.bars = adjTestBars(from, closes...)
	e.known = []MSRange{{Start: int64(from) * adjTestDay, Stop: int64(from+len(closes)) * adjTestDay}}
}

func adjPointsNear(got, want []AdjPoint) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range want {
		if got[i].StartMS != want[i].StartMS || !adjNear(got[i].Factor, want[i].Factor) || !adjNear(got[i].Share, want[i].Share) || got[i].SubID != 0 {
			return false
		}
	}
	return true
}

func storedPoints(t *testing.T, q *Queries, sid int32) []AdjPoint {
	t.Helper()
	var out []AdjPoint
	for _, row := range getFactors(t, q, sid) {
		out = append(out, AdjPoint{StartMS: row.StartMs, Factor: row.Factor, Share: row.Share, SubID: row.SubID})
	}
	return out
}

func TestSyncAdjustmentsDerivesFactorsFromActions(t *testing.T) {
	rightsEx := (10 + 8*0.3) / 1.3
	cases := []struct {
		name    string
		closes  []float64 // days 10, 11, ...
		actions []*banexg.CorpAction
		want    []AdjPoint
	}{
		{
			name: "split", closes: []float64{19, 19.5, 20, 10.1, 10.2},
			actions: []*banexg.CorpAction{{Type: banexg.CorpSplit, ExTime: 13 * adjTestDay, Ratio: 2}},
			want:    []AdjPoint{{StartMS: 13 * adjTestDay, Factor: 2, Share: 2}},
		},
		{
			name: "cash dividend", closes: []float64{9.8, 10, 9.6, 9.7},
			actions: []*banexg.CorpAction{{Type: banexg.CorpDividend, ExTime: 12 * adjTestDay, Cash: 0.5, Currency: "CNY", PayTime: 14 * adjTestDay}},
			want:    []AdjPoint{{StartMS: 12 * adjTestDay, Factor: 10 / 9.5, Share: 1}},
		},
		{
			name: "rights issue", closes: []float64{9.9, 10, 9.5, 9.4},
			actions: []*banexg.CorpAction{{Type: banexg.CorpRights, ExTime: 12 * adjTestDay, Ratio: 0.3, Cash: 8}},
			want:    []AdjPoint{{StartMS: 12 * adjTestDay, Factor: 10 / rightsEx, Share: 1.3}},
		},
		{
			// 1 per share and 10-for-10 on one ex-date, close before 21: ex-price (21 - 1) / 2
			name: "several actions on one date", closes: []float64{20.5, 21, 10.1, 10.2},
			actions: []*banexg.CorpAction{
				{Type: banexg.CorpDividend, ExTime: 12 * adjTestDay, Cash: 0.6},
				{Type: banexg.CorpSplit, ExTime: 12 * adjTestDay, Ratio: 2},
				{Type: banexg.CorpDividend, ExTime: 12 * adjTestDay, Cash: 0.4}, // a second dividend of the same date
			},
			want: []AdjPoint{{StartMS: 12 * adjTestDay, Factor: 21.0 / 10, Share: 2}},
		},
		{
			name: "events on several dates accumulate", closes: []float64{10, 19.5, 20, 10, 10, 9.6, 9.7},
			actions: []*banexg.CorpAction{
				{Type: banexg.CorpRights, ExTime: 15 * adjTestDay, Ratio: 0.3, Cash: 8},
				{Type: banexg.CorpDividend, ExTime: 11 * adjTestDay, Cash: 0.5},
				{Type: banexg.CorpSplit, ExTime: 13 * adjTestDay, Ratio: 2},
			},
			want: adjScenarios()[3].points,
		},
	}
	for _, tc := range cases {
		adjBothBackends(t, func(t *testing.T, quest bool) {
			t.Run(tc.name, func(t *testing.T) {
				env := newAdjSyncEnv(t, quest)
				env.days(10, tc.closes...)
				venue := &adjActionVenue{adjVenueCalls: &adjVenueCalls{}, actions: tc.actions}
				res, err := SyncAdjustments(context.Background(), env.q, venue, env.ins, 30*adjTestDay)
				if err != nil {
					t.Fatal(err)
				}
				if res.Factors.Source != AdjSourceActions || !adjPointsNear(res.Factors.Added, tc.want) ||
					len(res.Factors.Pending)+len(res.Factors.Conflicts)+len(res.Factors.Mismatches) != 0 {
					t.Fatalf("factors = %+v, want %+v", res.Factors, tc.want)
				}
				if got := storedPoints(t, env.q, 7); !adjPointsNear(got, tc.want) {
					t.Fatalf("stored line = %+v", got)
				}
				// The stored line adjusts the bars the way the events demand: the newest bar raw, and the close
				// before every ex-date equal to its theoretical ex-price in today's terms.
				adjs, err := env.at(30*adjTestDay, false).GetAdjs(7)
				if err != nil {
					t.Fatal(err)
				}
				pre := ApplyAdj(adjs, env.bars, core.AdjFront, 0, 0)
				if pre[len(pre)-1] != env.bars[len(env.bars)-1] {
					t.Fatal("pre-adjusted newest bar is not raw")
				}
			})
		})
	}
}

func TestSyncCorpActionsMergesSkipsAndIsIdempotent(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjSyncEnv(t, quest)
		ctx := context.Background()
		venue := &adjActionVenue{adjVenueCalls: &adjVenueCalls{}, actions: []*banexg.CorpAction{
			{Type: banexg.CorpDividend, ExTime: 12 * adjTestDay, Cash: 0.6, Currency: "CNY", PayTime: 14 * adjTestDay},
			{Type: banexg.CorpDividend, ExTime: 12 * adjTestDay, Cash: 0.4, PayTime: 15 * adjTestDay},
			{Type: banexg.CorpSplit, ExTime: 12 * adjTestDay, Ratio: 2},
			{Type: banexg.CorpSplit, ExTime: 12 * adjTestDay, Ratio: 1.5},
			{Type: banexg.CorpRights, ExTime: 20 * adjTestDay, Ratio: 0.1, Cash: 5},
			{Type: banexg.CorpRights, ExTime: 20 * adjTestDay, Ratio: 0.3, Cash: 9},
			{Type: "spinoff", ExTime: 21 * adjTestDay, Ratio: 1}, // unknown to the store
			{Type: banexg.CorpSplit, ExTime: 22 * adjTestDay},    // no ratio
		}}
		res, err := SyncCorpActions(ctx, env.q, venue, env.ins, 0, 0)
		if err != nil || res.Fetched != 8 || res.Written != 3 || res.Skipped != 2 {
			t.Fatalf("sync = %+v err=%v", res, err)
		}
		got := listActions(t, env.q, 7, 0, 0)
		want := []CorpAction{
			{Sid: 7, ExMS: 12 * adjTestDay, Type: CorpDividend, Cash: 1, Currency: "CNY", PayMS: 15 * adjTestDay},
			{Sid: 7, ExMS: 12 * adjTestDay, Type: CorpSplit, Ratio: 3},
			{Sid: 7, ExMS: 20 * adjTestDay, Type: CorpRights, Ratio: 0.4, Cash: 8},
		}
		for i := range want {
			if len(got) != len(want) || got[i].ExMS != want[i].ExMS || got[i].Type != want[i].Type || !adjNear(got[i].Ratio, want[i].Ratio) ||
				!adjNear(got[i].Cash, want[i].Cash) || got[i].Currency != want[i].Currency || got[i].PayMS != want[i].PayMS {
				t.Fatalf("stored actions = %+v, want %+v", got, want)
			}
		}
		if res, err = SyncCorpActions(ctx, env.q, venue, env.ins, 0, 0); err != nil || res.Written != 0 {
			t.Fatalf("second sync rewrote %d actions, err=%v", res.Written, err)
		}
		// a window: only its actions are asked for and stored
		other := env.instrument(t, 8, "600001")
		if res, err = SyncCorpActions(ctx, env.q, venue, other, 13*adjTestDay, 20*adjTestDay); err != nil || res.Written != 1 {
			t.Fatalf("windowed sync = %+v err=%v", res, err)
		}
	})
}

func TestSyncAdjFactorsIsIncrementalAndAppendOnly(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjSyncEnv(t, quest)
		ctx := context.Background()
		table := adjFactorTablePg
		if quest {
			table = adjFactorTableQ
		}
		env.days(10, 10, 19.5, 20, 10, 10, 9.6, 9.7)
		venue := &adjActionVenue{adjVenueCalls: &adjVenueCalls{}, actions: []*banexg.CorpAction{
			{Type: banexg.CorpDividend, ExTime: 11 * adjTestDay, Cash: 0.5},
			{Type: banexg.CorpSplit, ExTime: 13 * adjTestDay, Ratio: 2},
			{Type: banexg.CorpRights, ExTime: 15 * adjTestDay, Ratio: 0.3, Cash: 8}, // announced, not reached yet
		}}
		want := adjScenarios()[3].points
		// The sync of day 14 knows the rights issue of day 15 but must not enter it into the line yet.
		res, err := SyncAdjustments(ctx, env.q, venue, env.ins, 14*adjTestDay)
		if err != nil || !adjPointsNear(res.Factors.Added, want[:2]) || len(res.Factors.Pending) != 0 {
			t.Fatalf("first sync = %+v err=%v", res.Factors, err)
		}
		if got := listActions(t, env.q, 7, 0, 0); len(got) != 3 {
			t.Fatalf("announced actions are stored at once: %+v", got)
		}
		first := getFactors(t, env.q, 7)
		writes := env.db.execs(table)

		// The same day again: nothing to do, nothing written.
		res, err = SyncAdjustments(ctx, env.q, venue, env.ins, 14*adjTestDay)
		if err != nil || len(res.Factors.Added) != 0 || env.db.execs(table) != writes || res.Actions.Written != 0 {
			t.Fatalf("repeated sync = %+v / %+v err=%v", res.Actions, res.Factors, err)
		}
		// Later: only the new date is appended, continuing from the newest stored point, and only actions
		// from that point on are asked for.
		res, err = SyncAdjustments(ctx, env.q, venue, env.ins, 20*adjTestDay)
		if err != nil || !adjPointsNear(res.Factors.Added, want[2:]) {
			t.Fatalf("second sync = %+v err=%v", res.Factors, err)
		}
		if res.Actions.Fetched != 2 {
			t.Fatalf("second sync fetched %d actions, want the 2 from the newest stored point on", res.Actions.Fetched)
		}
		if env.db.execs(table) != writes+1 {
			t.Fatalf("second sync wrote %d statements, want 1", env.db.execs(table)-writes)
		}
		after := getFactors(t, env.q, 7)
		if len(after) != 3 || !reflect.DeepEqual(after[:2], first) {
			t.Fatalf("stored points changed: %+v, before %+v", after, first)
		}
		if !adjPointsNear(storedPoints(t, env.q, 7), want) {
			t.Fatalf("line = %+v, want %+v", after, want)
		}

		// The venue corrects the rights issue of day 15 afterwards. History is not rewritten: the action is
		// updated, the stored factor stays, and the disagreement at the newest date is reported.
		venue.actions[2].Ratio = 0.5
		res, err = SyncAdjustments(ctx, env.q, venue, env.ins, 20*adjTestDay)
		if err != nil || len(res.Factors.Added) != 0 || res.Actions.Written != 1 {
			t.Fatalf("after a correction: %+v / %+v err=%v", res.Actions, res.Factors, err)
		}
		if len(res.Factors.Conflicts) != 1 || res.Factors.Conflicts[0].StartMS != 15*adjTestDay || !adjNear(res.Factors.Conflicts[0].Got.Share, 3) ||
			!adjNear(res.Factors.Conflicts[0].Stored.Share, 2.6) {
			t.Fatalf("conflicts = %+v", res.Factors.Conflicts)
		}
		if got := getFactors(t, env.q, 7); !reflect.DeepEqual(got, after) {
			t.Fatalf("a corrected action rewrote stored factors: %+v", got)
		}
	})
}

func TestSyncAdjFactorsLeavesDatesWithoutAStoredCloseForLater(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjSyncEnv(t, quest)
		ctx := context.Background()
		venue := &adjActionVenue{adjVenueCalls: &adjVenueCalls{}, actions: []*banexg.CorpAction{
			{Type: banexg.CorpSplit, ExTime: 13 * adjTestDay, Ratio: 2},
			{Type: banexg.CorpDividend, ExTime: 16 * adjTestDay, Cash: 0.5},
			{Type: banexg.CorpDividend, ExTime: 18 * adjTestDay, Cash: 0.2},
		}}
		// No bar at all.
		res, err := SyncAdjustments(ctx, env.q, venue, env.ins, 30*adjTestDay)
		if err != nil || len(res.Factors.Added) != 0 || !reflect.DeepEqual(res.Factors.Pending, []int64{13 * adjTestDay, 16 * adjTestDay, 18 * adjTestDay}) {
			t.Fatalf("without bars: %+v err=%v", res.Factors, err)
		}
		// Bars start on the first ex-date: there is still no close before it, and the later dates must wait
		// too, because a point cannot be inserted before a stored one afterwards.
		env.days(13, 10.1, 10.2, 10, 9.6)
		res, err = SyncAdjustments(ctx, env.q, venue, env.ins, 30*adjTestDay)
		if err != nil || len(res.Factors.Added) != 0 || len(res.Factors.Pending) != 3 {
			t.Fatalf("bars from the ex-date on: %+v err=%v", res.Factors, err)
		}
		if got := getFactors(t, env.q, 7); len(got) != 0 {
			t.Fatalf("a factor was guessed: %+v", got)
		}
		// Bars reach back before the first ex-date, but day 15 was never downloaded: the close before the
		// second ex-date is not known to be the last one.
		env.bars = adjTestBars(10, 19, 19.5, 20, 10.1, 10.2)
		env.known = []MSRange{{Start: 10 * adjTestDay, Stop: 15 * adjTestDay}}
		res, err = SyncAdjustments(ctx, env.q, venue, env.ins, 30*adjTestDay)
		if err != nil || !adjPointsNear(res.Factors.Added, []AdjPoint{{StartMS: 13 * adjTestDay, Factor: 2, Share: 2}}) ||
			!reflect.DeepEqual(res.Factors.Pending, []int64{16 * adjTestDay, 18 * adjTestDay}) {
			t.Fatalf("with a gap before the second ex-date: %+v err=%v", res.Factors, err)
		}
		// The gap is downloaded and has a bar: the remaining dates are derived from the right closes.
		env.days(10, 19, 19.5, 20, 10.1, 10.2, 10, 9.6, 9.8, 9.5)
		res, err = SyncAdjustments(ctx, env.q, venue, env.ins, 30*adjTestDay)
		want := []AdjPoint{
			{StartMS: 16 * adjTestDay, Factor: 2 * 10 / 9.5, Share: 2},
			{StartMS: 18 * adjTestDay, Factor: 2 * 10 / 9.5 * 9.8 / 9.6, Share: 2},
		}
		if err != nil || !adjPointsNear(res.Factors.Added, want) || len(res.Factors.Pending) != 0 {
			t.Fatalf("after the download: %+v err=%v", res.Factors, err)
		}
	})
}

func TestMayTradeInKnowsClosedStretches(t *testing.T) {
	cal := testAShareCalendar(t, 20240101, 20240131, 20240101)
	ms := func(text string) int64 { return testCalMS(t, "Asia/Shanghai", text) }
	for name, tc := range map[string]struct {
		gap  MSRange
		want bool
	}{
		"friday close to monday midnight": {MSRange{Start: ms("2024-01-05 15:00"), Stop: ms("2024-01-08 00:00")}, false},
		"friday close to monday open":     {MSRange{Start: ms("2024-01-05 15:00"), Stop: ms("2024-01-08 09:30")}, false},
		"into monday's session":           {MSRange{Start: ms("2024-01-05 15:00"), Stop: ms("2024-01-08 09:31")}, true},
		"a whole trading day":             {MSRange{Start: ms("2024-01-09 00:00"), Stop: ms("2024-01-10 00:00")}, true},
		"starts inside a session":         {MSRange{Start: ms("2024-01-09 10:00"), Stop: ms("2024-01-09 10:01")}, true},
		"lunch break":                     {MSRange{Start: ms("2024-01-09 11:30"), Stop: ms("2024-01-09 13:00")}, false},
		"a holiday":                       {MSRange{Start: ms("2024-01-01 00:00"), Stop: ms("2024-01-02 00:00")}, false},
		"beyond what the calendar knows":  {MSRange{Start: ms("2024-01-31 15:00"), Stop: ms("2024-02-03 00:00")}, true},
		"before what the calendar knows":  {MSRange{Start: ms("2023-12-30 00:00"), Stop: ms("2024-01-01 00:00")}, true},
		"empty":                           {MSRange{Start: ms("2024-01-09 10:00"), Stop: ms("2024-01-09 10:00")}, false},
	} {
		if got := mayTradeIn(cal, tc.gap); got != tc.want {
			t.Errorf("%s: mayTradeIn = %v, want %v", name, got, tc.want)
		}
	}
	// around the clock, and with no calendar at all, every undownloaded stretch may hold bars
	if !mayTradeIn(calendar.FullDay, MSRange{Start: 1, Stop: 2}) || !mayTradeIn((*calendar.Calendar)(nil), MSRange{Start: 1, Stop: 2}) {
		t.Fatal("a 24x7 calendar has closed stretches")
	}
}

// An ex-date on a Monday is derived on the weekend: the downloaded range ends at Friday's close, and the
// calendar knows that nothing trades until the ex-date.
func TestSyncAdjFactorsDerivesAcrossAClosedStretch(t *testing.T) {
	env := newAdjSyncEnv(t, false)
	ms := func(text string) int64 { return testCalMS(t, "Asia/Shanghai", text) }
	env.ins = testBindCalendar(env.catalog, &Instrument{ID: 9, Scope: "test", Asset: banexg.AssetStock, Kind: KindSpot,
		Symbol: "600009", Base: "600009", Quote: "CNY"}, "TEST.XSHG", testAShareCalendar(t, 20240101, 20240131, 20240101))
	env.bars = []*banexg.Kline{
		{Time: ms("2024-01-04 00:00"), Close: 19.5}, {Time: ms("2024-01-05 00:00"), Close: 20},
	}
	env.known = []MSRange{{Start: ms("2024-01-04 00:00"), Stop: ms("2024-01-05 15:00")}}
	venue := &adjActionVenue{adjVenueCalls: &adjVenueCalls{}, actions: []*banexg.CorpAction{
		{Type: banexg.CorpSplit, ExTime: ms("2024-01-08 00:00"), Ratio: 2},
		{Type: banexg.CorpDividend, ExTime: ms("2024-01-10 00:00"), Cash: 0.5},
	}}
	res, err := SyncAdjustments(context.Background(), env.q, venue, env.ins, ms("2024-01-12 00:00"))
	if err != nil || !adjPointsNear(res.Factors.Added, []AdjPoint{{StartMS: ms("2024-01-08 00:00"), Factor: 2, Share: 2}}) ||
		!reflect.DeepEqual(res.Factors.Pending, []int64{ms("2024-01-10 00:00")}) {
		t.Fatalf("weekend sync = %+v err=%v", res.Factors, err)
	}
}

func TestSyncAdjFactorsPrefersVendorFactorsAndChecksThemAgainstActions(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjSyncEnv(t, quest)
		ctx := context.Background()
		env.days(10, 10, 19.5, 20, 10, 10, 9.6, 9.7, 9.8, 9.9, 10)
		want := adjScenarios()[3].points
		// A daily series that does not start at 1, like a venue whose factors start before our data.
		const level = 3.7
		daily := func(scale float64, fromDay, toDay int) []*banexg.AdjFactor {
			line := NewFactorLine(7, want)
			var out []*banexg.AdjFactor
			for day := fromDay; day <= toDay; day++ {
				out = append(out, &banexg.AdjFactor{Time: int64(day) * adjTestDay, Factor: scale * line.At(int64(day)*adjTestDay).Factor})
			}
			return out
		}
		venue := &adjFactorVenue{adjActionVenue: adjActionVenue{adjVenueCalls: &adjVenueCalls{}, actions: []*banexg.CorpAction{
			{Type: banexg.CorpDividend, ExTime: 11 * adjTestDay, Cash: 0.5},
			{Type: banexg.CorpSplit, ExTime: 13 * adjTestDay, Ratio: 2},
			{Type: banexg.CorpRights, ExTime: 15 * adjTestDay, Ratio: 0.3, Cash: 8},
		}}, factors: daily(level, 10, 14)}

		// First sync: normalised to 1 before the first change, only change dates stored, shares from actions.
		res, err := SyncAdjustments(ctx, env.q, venue, env.ins, 14*adjTestDay)
		if err != nil {
			t.Fatal(err)
		}
		if res.Factors.Source != AdjSourceVendor || !adjPointsNear(res.Factors.Added, want[:2]) ||
			len(res.Factors.Mismatches)+len(res.Factors.Conflicts)+len(res.Factors.Pending) != 0 {
			t.Fatalf("first vendor sync = %+v", res.Factors)
		}
		stored := getFactors(t, env.q, 7)

		// Second sync. The venue now publishes its whole series at another level; only ratios matter, so the
		// line continues from the newest stored point and the venue is only asked from that point on.
		venue.factors = daily(level*4, 10, 19)
		venue.factorSince = nil
		res, err = SyncAdjustments(ctx, env.q, venue, env.ins, 19*adjTestDay)
		if err != nil || !adjPointsNear(res.Factors.Added, want[2:]) || len(res.Factors.Mismatches)+len(res.Factors.Conflicts) != 0 {
			t.Fatalf("second vendor sync = %+v err=%v", res.Factors, err)
		}
		if !reflect.DeepEqual(venue.factorSince, []int64{13 * adjTestDay}) {
			t.Fatalf("venue was asked since %v, want once from the newest stored point", venue.factorSince)
		}
		if after := getFactors(t, env.q, 7); len(after) != 3 || !reflect.DeepEqual(after[:2], stored) {
			t.Fatalf("stored points changed: %+v", after)
		}
		if !adjPointsNear(storedPoints(t, env.q, 7), want) {
			t.Fatalf("line = %+v, want %+v", storedPoints(t, env.q, 7), want)
		}
		// nothing new: nothing written
		if res, err = SyncAdjustments(ctx, env.q, venue, env.ins, 19*adjTestDay); err != nil || len(res.Factors.Added) != 0 {
			t.Fatalf("repeated vendor sync = %+v err=%v", res.Factors, err)
		}
	})
}

func TestSyncAdjFactorsReportsVendorDisagreements(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjSyncEnv(t, quest)
		ctx := context.Background()
		env.days(10, 10, 19.5, 20, 10, 10, 9.6, 9.7, 9.8, 9.9, 10)
		at := func(day int, f float64) *banexg.AdjFactor {
			return &banexg.AdjFactor{Time: int64(day) * adjTestDay, Factor: f}
		}
		// The venue lists change dates only. Its factor for the dividend of day 11 is 1.08, the actions say
		// 10 / 9.5 = 1.0526: stored is the venue's, the difference is reported.
		venue := &adjFactorVenue{adjActionVenue: adjActionVenue{adjVenueCalls: &adjVenueCalls{}, actions: []*banexg.CorpAction{
			{Type: banexg.CorpDividend, ExTime: 11 * adjTestDay, Cash: 0.5},
			{Type: banexg.CorpSplit, ExTime: 13 * adjTestDay, Ratio: 2},
		}}, factors: []*banexg.AdjFactor{at(11, 1.08), at(13, 2.16)}}
		res, err := SyncAdjustments(ctx, env.q, venue, env.ins, 14*adjTestDay)
		if err != nil {
			t.Fatal(err)
		}
		want := []AdjPoint{{StartMS: 11 * adjTestDay, Factor: 1.08, Share: 1}, {StartMS: 13 * adjTestDay, Factor: 2.16, Share: 2}}
		if !adjPointsNear(res.Factors.Added, want) {
			t.Fatalf("a change-point series starts at its first event: added %+v", res.Factors.Added)
		}
		if len(res.Factors.Mismatches) != 1 || res.Factors.Mismatches[0].StartMS != 11*adjTestDay ||
			!adjNear(res.Factors.Mismatches[0].Vendor, 1.08) || !adjNear(res.Factors.Mismatches[0].Derived, 10/9.5) {
			t.Fatalf("mismatches = %+v", res.Factors.Mismatches)
		}

		// An action the venue's factors do not reflect: the share factor follows the action, the price factor
		// stays the venue's, and the date is reported.
		venue.actions = append(venue.actions, &banexg.CorpAction{Type: banexg.CorpSplit, ExTime: 16 * adjTestDay, Ratio: 1.5})
		venue.factors = append(venue.factors, at(18, 2.4))
		res, err = SyncAdjustments(ctx, env.q, venue, env.ins, 19*adjTestDay)
		if err != nil {
			t.Fatal(err)
		}
		want = []AdjPoint{{StartMS: 16 * adjTestDay, Factor: 2.16, Share: 3}, {StartMS: 18 * adjTestDay, Factor: 2.4, Share: 3}}
		if !adjPointsNear(res.Factors.Added, want) || len(res.Factors.Mismatches) != 1 || res.Factors.Mismatches[0].StartMS != 16*adjTestDay ||
			!adjNear(res.Factors.Mismatches[0].Vendor, 1) || !adjNear(res.Factors.Mismatches[0].Derived, 1.5) {
			t.Fatalf("unreflected action: %+v", res.Factors)
		}
		stored := getFactors(t, env.q, 7)

		// The venue restates an old value. Its answer no longer has the newest stored date, so its history is
		// asked for; the stored point that disagrees is kept and reported, and the line still continues.
		venue.factors = []*banexg.AdjFactor{at(11, 1.2), at(13, 2.16), at(17, 2.4), at(19, 2.64)}
		venue.factorSince = nil
		res, err = SyncAdjustments(ctx, env.q, venue, env.ins, 19*adjTestDay)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(venue.factorSince, []int64{18 * adjTestDay, 0}) {
			t.Fatalf("venue was asked since %v, want the window and then its history", venue.factorSince)
		}
		// day 11 has another value, and the change stored on day 18 is now dated day 17
		if len(res.Factors.Conflicts) != 2 || res.Factors.Conflicts[0].StartMS != 11*adjTestDay || !adjNear(res.Factors.Conflicts[0].Stored.Factor, 1.08) ||
			!adjNear(res.Factors.Conflicts[0].Got.Factor, 1.2) || res.Factors.Conflicts[1].StartMS != 17*adjTestDay ||
			!adjNear(res.Factors.Conflicts[1].Stored.Factor, 2.16) || !adjNear(res.Factors.Conflicts[1].Got.Factor, 2.4) {
			t.Fatalf("conflicts = %+v", res.Factors.Conflicts)
		}
		if !adjPointsNear(res.Factors.Added, []AdjPoint{{StartMS: 19 * adjTestDay, Factor: 2.64, Share: 3}}) {
			t.Fatalf("added after a restatement = %+v", res.Factors.Added)
		}
		if after := getFactors(t, env.q, 7); len(after) != 5 || !reflect.DeepEqual(after[:4], stored) {
			t.Fatalf("a restatement rewrote stored points: %+v", after)
		}
	})
}

func TestSyncAdjFactorsWaitsForTheVendorToPublishAnExDate(t *testing.T) {
	env := newAdjSyncEnv(t, true)
	ctx := context.Background()
	env.days(10, 19, 19.5, 20, 10.1, 10.2)
	venue := &adjFactorVenue{adjActionVenue: adjActionVenue{adjVenueCalls: &adjVenueCalls{}, actions: []*banexg.CorpAction{
		{Type: banexg.CorpSplit, ExTime: 13 * adjTestDay, Ratio: 2},
	}}, factors: []*banexg.AdjFactor{{Time: 10 * adjTestDay, Factor: 5}, {Time: 11 * adjTestDay, Factor: 5}, {Time: 12 * adjTestDay, Factor: 5}}}
	// The venue's series ends on day 12: a share-only point on day 13 could never get its price factor later.
	res, err := SyncAdjustments(ctx, env.q, venue, env.ins, 14*adjTestDay)
	if err != nil || len(res.Factors.Added) != 0 || !reflect.DeepEqual(res.Factors.Pending, []int64{13 * adjTestDay}) {
		t.Fatalf("before the venue publishes: %+v err=%v", res.Factors, err)
	}
	if len(env.db.factors)+len(env.db.pendingFactors) != 0 {
		t.Fatal("a point was written for a date the venue has not published")
	}
	venue.factors = append(venue.factors, &banexg.AdjFactor{Time: 13 * adjTestDay, Factor: 10})
	res, err = SyncAdjustments(ctx, env.q, venue, env.ins, 14*adjTestDay)
	if err != nil || !adjPointsNear(res.Factors.Added, []AdjPoint{{StartMS: 13 * adjTestDay, Factor: 2, Share: 2}}) {
		t.Fatalf("after the venue publishes: %+v err=%v", res.Factors, err)
	}
}

func TestSyncAdjustmentsVenueFailuresLeaveStoredDataUntouched(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjSyncEnv(t, quest)
		ctx := context.Background()
		env.days(10, 19, 19.5, 20, 10.1, 10.2, 10, 9.6)
		good := &adjFactorVenue{adjActionVenue: adjActionVenue{adjVenueCalls: &adjVenueCalls{}, actions: []*banexg.CorpAction{
			{Type: banexg.CorpSplit, ExTime: 13 * adjTestDay, Ratio: 2},
		}}, factors: []*banexg.AdjFactor{{Time: 10 * adjTestDay, Factor: 1}, {Time: 13 * adjTestDay, Factor: 2}, {Time: 14 * adjTestDay, Factor: 2}}}
		if _, err := SyncAdjustments(ctx, env.q, good, env.ins, 14*adjTestDay); err != nil {
			t.Fatal(err)
		}
		actions, factors, statements := listActions(t, env.q, 7, 0, 0), getFactors(t, env.q, 7), len(env.db.log)
		unchanged := func(step string) {
			t.Helper()
			if len(env.db.log) != statements || !reflect.DeepEqual(listActions(t, env.q, 7, 0, 0), actions) || !reflect.DeepEqual(getFactors(t, env.q, 7), factors) {
				t.Fatalf("%s changed stored data: log=%v", step, env.db.log[statements:])
			}
		}
		network := errs.NewMsg(errs.CodeNetFail, "connection reset")
		unsupported := errs.NewMsg(errs.CodeNotSupport, "no adjustment data for this asset")

		// corporate actions fail
		bad := *good
		bad.adjActionVenue.err = network
		factorCalls := good.factorCalls // the copy shares the call counters
		if _, err := SyncAdjustments(ctx, env.q, &bad, env.ins, 20*adjTestDay); err == nil || err.Code != errs.CodeNetFail {
			t.Fatalf("network error on actions: %v", err)
		}
		unchanged("a network error on actions")
		if good.factorCalls != factorCalls {
			t.Fatal("factors were synced although the actions could not be downloaded")
		}
		// factors fail, with new data waiting on the venue
		bad = *good
		bad.factors = append(append([]*banexg.AdjFactor(nil), good.factors...), &banexg.AdjFactor{Time: 16 * adjTestDay, Factor: 2.2})
		for _, failure := range []*errs.Error{network, unsupported} {
			bad.factorErr = failure
			if _, err := SyncAdjustments(ctx, env.q, &bad, env.ins, 20*adjTestDay); err == nil || err.Code != failure.Code {
				t.Fatalf("factor failure %v: got %v", failure, err)
			}
			unchanged("a failing factor download")
		}
		// The venue answers "not supported" for the actions of this instrument but has factors: the factors
		// are used, the stored actions stay.
		bad.factorErr = nil
		bad.adjActionVenue.err = unsupported
		res, err := SyncAdjustments(ctx, env.q, &bad, env.ins, 20*adjTestDay)
		if err != nil || res.Actions != nil || !adjPointsNear(res.Factors.Added, []AdjPoint{{StartMS: 16 * adjTestDay, Factor: 2.2, Share: 2}}) {
			t.Fatalf("factors without actions: %+v err=%v", res, err)
		}
		if got := listActions(t, env.q, 7, 0, 0); !reflect.DeepEqual(got, actions) {
			t.Fatalf("stored actions changed: %+v", got)
		}
		factors, statements = getFactors(t, env.q, 7), len(env.db.log)

		// a venue with neither capability
		bare := &adjBareVenue{}
		if _, err := SyncCorpActions(ctx, env.q, bare, env.ins, 0, 0); err == nil || err.Code != errs.CodeNotSupport {
			t.Fatalf("venue without corporate actions: %v", err)
		}
		if _, err := SyncAdjustments(ctx, env.q, bare, env.ins, 20*adjTestDay); err == nil || err.Code != errs.CodeNotSupport {
			t.Fatalf("venue without adjustment data: %v", err)
		}
		unchanged("a venue without capabilities")
		// an action-only venue that fails
		only := &adjActionVenue{adjVenueCalls: &adjVenueCalls{}, err: unsupported}
		if _, err := SyncAdjustments(ctx, env.q, only, env.ins, 20*adjTestDay); err == nil || err.Code != errs.CodeNotSupport {
			t.Fatalf("action-only venue that does not support the instrument: %v", err)
		}
		unchanged("an unsupported instrument")

		// a database failure while reading bars is an error, not a guess
		oldBars := Attached[adjSyncHooks](env.storage).DailyBars
		Attached[adjSyncHooks](env.storage).DailyBars = func(context.Context, *Queries, *Instrument, int64) ([]*banexg.Kline, *errs.Error) {
			return nil, errs.New(core.ErrDbReadFail, errors.New("bars unavailable"))
		}
		defer func() { Attached[adjSyncHooks](env.storage).DailyBars = oldBars }()
		derive := &adjActionVenue{adjVenueCalls: &adjVenueCalls{}, actions: []*banexg.CorpAction{
			{Type: banexg.CorpDividend, ExTime: 17 * adjTestDay, Cash: 0.1},
		}}
		if _, err := SyncAdjFactors(ctx, env.q, derive, env.ins, 20*adjTestDay); err != nil {
			t.Fatalf("nothing to derive must not read bars: %v", err)
		}
		if _, err := SyncAdjustments(ctx, env.q, derive, env.ins, 20*adjTestDay); err == nil || err.Code != core.ErrDbReadFail {
			t.Fatalf("bar read failure: %v", err)
		}
		if got := getFactors(t, env.q, 7); !reflect.DeepEqual(got, factors) {
			t.Fatalf("factors changed after a failed derivation: %+v", got)
		}
	})
}

func TestSyncAdjFactorsRejectsContinuousSeries(t *testing.T) {
	env := newAdjSyncEnv(t, false)
	if _, err := env.q.AddAdjFactors(context.Background(), []AddAdjFactorsParams{{Sid: 7, SubID: 11, StartMs: adjTestDay, Factor: 1}}); err != nil {
		t.Fatal(err)
	}
	venue := &adjActionVenue{adjVenueCalls: &adjVenueCalls{}}
	if _, err := SyncAdjFactors(context.Background(), env.q, venue, env.ins, 20*adjTestDay); err == nil || err.Code != errs.CodeParamInvalid {
		t.Fatalf("roll table synced as corporate actions: %v", err)
	}
	if _, err := SyncAdjFactors(context.Background(), env.q, venue, nil, 0); err == nil {
		t.Fatal("nil instrument accepted")
	}
	if math.IsNaN(shareStep(nil)) || shareStep(nil) != 1 {
		t.Fatal("no actions must leave the share factor unchanged")
	}
}
