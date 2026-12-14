package download

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/adjust/adjusttest"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func newAdjSyncEnv(t *testing.T, quest bool) *adjusttest.AdjSyncEnv {
	t.Helper()
	env := &adjusttest.AdjSyncEnv{AdjTestEnv: adjusttest.NewAdjTestEnv(t, quest, 5)}
	env.Ins = env.Instrument(t, 7, "600000")
	hooks := storage.Attached[adjSyncHooks](env.Storage)
	hooks.DailyBars = func(_ context.Context, _ *storage.Queries, ins *orm.Instrument, endMS int64) ([]*banexg.Kline, *errs.Error) {
		env.Reads++
		var out []*banexg.Kline
		for _, bar := range env.Bars {
			if ins.ID == env.Ins.ID && bar.Time < endMS {
				out = append(out, bar)
			}
		}
		return out, nil
	}
	hooks.KnownDailyRanges = func(_ context.Context, _ *storage.Queries, _ *orm.Instrument, _, _ int64) ([]orm.MSRange, *errs.Error) {
		return env.Known, nil
	}
	return env
}

func TestSyncAdjustmentsDerivesFactorsFromActions(t *testing.T) {
	rightsEx := (10 + 8*0.3) / 1.3
	cases := []struct {
		name    string
		closes  []float64 // days 10, 11, ...
		actions []*banexg.CorpAction
		want    []orm.AdjPoint
	}{
		{
			name: "split", closes: []float64{19, 19.5, 20, 10.1, 10.2},
			actions: []*banexg.CorpAction{{Type: banexg.CorpSplit, ExTime: 13 * ormtest.AdjTestDay, Ratio: 2}},
			want:    []orm.AdjPoint{{StartMS: 13 * ormtest.AdjTestDay, Factor: 2, Share: 2}},
		},
		{
			name: "cash dividend", closes: []float64{9.8, 10, 9.6, 9.7},
			actions: []*banexg.CorpAction{{Type: banexg.CorpDividend, ExTime: 12 * ormtest.AdjTestDay, Cash: 0.5, Currency: "CNY", PayTime: 14 * ormtest.AdjTestDay}},
			want:    []orm.AdjPoint{{StartMS: 12 * ormtest.AdjTestDay, Factor: 10 / 9.5, Share: 1}},
		},
		{
			name: "rights issue", closes: []float64{9.9, 10, 9.5, 9.4},
			actions: []*banexg.CorpAction{{Type: banexg.CorpRights, ExTime: 12 * ormtest.AdjTestDay, Ratio: 0.3, Cash: 8}},
			want:    []orm.AdjPoint{{StartMS: 12 * ormtest.AdjTestDay, Factor: 10 / rightsEx, Share: 1.3}},
		},
		{
			// 1 per share and 10-for-10 on one ex-date, close before 21: ex-price (21 - 1) / 2
			name: "several actions on one date", closes: []float64{20.5, 21, 10.1, 10.2},
			actions: []*banexg.CorpAction{
				{Type: banexg.CorpDividend, ExTime: 12 * ormtest.AdjTestDay, Cash: 0.6},
				{Type: banexg.CorpSplit, ExTime: 12 * ormtest.AdjTestDay, Ratio: 2},
				{Type: banexg.CorpDividend, ExTime: 12 * ormtest.AdjTestDay, Cash: 0.4}, // a second dividend of the same date
			},
			want: []orm.AdjPoint{{StartMS: 12 * ormtest.AdjTestDay, Factor: 21.0 / 10, Share: 2}},
		},
		{
			name: "events on several dates accumulate", closes: []float64{10, 19.5, 20, 10, 10, 9.6, 9.7},
			actions: []*banexg.CorpAction{
				{Type: banexg.CorpRights, ExTime: 15 * ormtest.AdjTestDay, Ratio: 0.3, Cash: 8},
				{Type: banexg.CorpDividend, ExTime: 11 * ormtest.AdjTestDay, Cash: 0.5},
				{Type: banexg.CorpSplit, ExTime: 13 * ormtest.AdjTestDay, Ratio: 2},
			},
			want: ormtest.AdjScenarios()[3].Points,
		},
	}
	for _, tc := range cases {
		ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
			t.Run(tc.name, func(t *testing.T) {
				env := newAdjSyncEnv(t, quest)
				env.Days(10, tc.closes...)
				venue := &ormtest.AdjActionVenue{AdjVenueCalls: &ormtest.AdjVenueCalls{}, Actions: tc.actions}
				res, err := SyncAdjustments(context.Background(), env.Q, venue, env.Ins, 30*ormtest.AdjTestDay)
				if err != nil {
					t.Fatal(err)
				}
				if res.Factors.Source != AdjSourceActions || !ormtest.AdjPointsNear(res.Factors.Added, tc.want) ||
					len(res.Factors.Pending)+len(res.Factors.Conflicts)+len(res.Factors.Mismatches) != 0 {
					t.Fatalf("factors = %+v, want %+v", res.Factors, tc.want)
				}
				if got := adjusttest.StoredPoints(t, env.Q, 7); !ormtest.AdjPointsNear(got, tc.want) {
					t.Fatalf("stored line = %+v", got)
				}
				// The stored line adjusts the bars the way the events demand: the newest bar raw, and the close
				// before every ex-date equal to its theoretical ex-price in today's terms.
				adjs, err := On(env.At(30*ormtest.AdjTestDay, false)).GetAdjs(context.Background(), 7)
				if err != nil {
					t.Fatal(err)
				}
				pre := ApplyAdj(adjs, env.Bars, core.AdjFront, 0, 0)
				if pre[len(pre)-1] != env.Bars[len(env.Bars)-1] {
					t.Fatal("pre-adjusted newest bar is not raw")
				}
			})
		})
	}
}

func TestSyncCorpActionsMergesSkipsAndIsIdempotent(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjSyncEnv(t, quest)
		ctx := context.Background()
		venue := &ormtest.AdjActionVenue{AdjVenueCalls: &ormtest.AdjVenueCalls{}, Actions: []*banexg.CorpAction{
			{Type: banexg.CorpDividend, ExTime: 12 * ormtest.AdjTestDay, Cash: 0.6, Currency: "CNY", PayTime: 14 * ormtest.AdjTestDay},
			{Type: banexg.CorpDividend, ExTime: 12 * ormtest.AdjTestDay, Cash: 0.4, PayTime: 15 * ormtest.AdjTestDay},
			{Type: banexg.CorpSplit, ExTime: 12 * ormtest.AdjTestDay, Ratio: 2},
			{Type: banexg.CorpSplit, ExTime: 12 * ormtest.AdjTestDay, Ratio: 1.5},
			{Type: banexg.CorpRights, ExTime: 20 * ormtest.AdjTestDay, Ratio: 0.1, Cash: 5},
			{Type: banexg.CorpRights, ExTime: 20 * ormtest.AdjTestDay, Ratio: 0.3, Cash: 9},
			{Type: "spinoff", ExTime: 21 * ormtest.AdjTestDay, Ratio: 1}, // unknown to the store
			{Type: banexg.CorpSplit, ExTime: 22 * ormtest.AdjTestDay},    // no ratio
		}}
		res, err := SyncCorpActions(ctx, env.Q, venue, env.Ins, 0, 0)
		if err != nil || res.Fetched != 8 || res.Written != 3 || res.Skipped != 2 {
			t.Fatalf("sync = %+v err=%v", res, err)
		}
		got := adjusttest.ListActions(t, env.Q, 7, 0, 0)
		want := []orm.CorpAction{
			{Sid: 7, ExMS: 12 * ormtest.AdjTestDay, Type: orm.CorpDividend, Cash: 1, Currency: "CNY", PayMS: 15 * ormtest.AdjTestDay},
			{Sid: 7, ExMS: 12 * ormtest.AdjTestDay, Type: orm.CorpSplit, Ratio: 3},
			{Sid: 7, ExMS: 20 * ormtest.AdjTestDay, Type: orm.CorpRights, Ratio: 0.4, Cash: 8},
		}
		for i := range want {
			if len(got) != len(want) || got[i].ExMS != want[i].ExMS || got[i].Type != want[i].Type || !ormtest.AdjNear(got[i].Ratio, want[i].Ratio) ||
				!ormtest.AdjNear(got[i].Cash, want[i].Cash) || got[i].Currency != want[i].Currency || got[i].PayMS != want[i].PayMS {
				t.Fatalf("stored actions = %+v, want %+v", got, want)
			}
		}
		if res, err = SyncCorpActions(ctx, env.Q, venue, env.Ins, 0, 0); err != nil || res.Written != 0 {
			t.Fatalf("second sync rewrote %d actions, err=%v", res.Written, err)
		}
		// a window: only its actions are asked for and stored
		other := env.Instrument(t, 8, "600001")
		if res, err = SyncCorpActions(ctx, env.Q, venue, other, 13*ormtest.AdjTestDay, 20*ormtest.AdjTestDay); err != nil || res.Written != 1 {
			t.Fatalf("windowed sync = %+v err=%v", res, err)
		}
	})
}

func TestSyncAdjFactorsIsIncrementalAndAppendOnly(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjSyncEnv(t, quest)
		ctx := context.Background()
		table := adjust.AdjFactorTablePg
		if quest {
			table = adjust.AdjFactorTableQ
		}
		env.Days(10, 10, 19.5, 20, 10, 10, 9.6, 9.7)
		venue := &ormtest.AdjActionVenue{AdjVenueCalls: &ormtest.AdjVenueCalls{}, Actions: []*banexg.CorpAction{
			{Type: banexg.CorpDividend, ExTime: 11 * ormtest.AdjTestDay, Cash: 0.5},
			{Type: banexg.CorpSplit, ExTime: 13 * ormtest.AdjTestDay, Ratio: 2},
			{Type: banexg.CorpRights, ExTime: 15 * ormtest.AdjTestDay, Ratio: 0.3, Cash: 8}, // announced, not reached yet
		}}
		want := ormtest.AdjScenarios()[3].Points
		// The sync of day 14 knows the rights issue of day 15 but must not enter it into the line yet.
		res, err := SyncAdjustments(ctx, env.Q, venue, env.Ins, 14*ormtest.AdjTestDay)
		if err != nil || !ormtest.AdjPointsNear(res.Factors.Added, want[:2]) || len(res.Factors.Pending) != 0 {
			t.Fatalf("first sync = %+v err=%v", res.Factors, err)
		}
		if got := adjusttest.ListActions(t, env.Q, 7, 0, 0); len(got) != 3 {
			t.Fatalf("announced actions are stored at once: %+v", got)
		}
		first := adjusttest.GetFactors(t, env.Q, 7)
		writes := env.Db.Execs(table)

		// The same day again: nothing to do, nothing written.
		res, err = SyncAdjustments(ctx, env.Q, venue, env.Ins, 14*ormtest.AdjTestDay)
		if err != nil || len(res.Factors.Added) != 0 || env.Db.Execs(table) != writes || res.Actions.Written != 0 {
			t.Fatalf("repeated sync = %+v / %+v err=%v", res.Actions, res.Factors, err)
		}
		// Later: only the new date is appended, continuing from the newest stored point, and only actions
		// from that point on are asked for.
		res, err = SyncAdjustments(ctx, env.Q, venue, env.Ins, 20*ormtest.AdjTestDay)
		if err != nil || !ormtest.AdjPointsNear(res.Factors.Added, want[2:]) {
			t.Fatalf("second sync = %+v err=%v", res.Factors, err)
		}
		if res.Actions.Fetched != 2 {
			t.Fatalf("second sync fetched %d actions, want the 2 from the newest stored point on", res.Actions.Fetched)
		}
		if env.Db.Execs(table) != writes+1 {
			t.Fatalf("second sync wrote %d statements, want 1", env.Db.Execs(table)-writes)
		}
		after := adjusttest.GetFactors(t, env.Q, 7)
		if len(after) != 3 || !reflect.DeepEqual(after[:2], first) {
			t.Fatalf("stored points changed: %+v, before %+v", after, first)
		}
		if !ormtest.AdjPointsNear(adjusttest.StoredPoints(t, env.Q, 7), want) {
			t.Fatalf("line = %+v, want %+v", after, want)
		}

		// The venue corrects the rights issue of day 15 afterwards. History is not rewritten: the action is
		// updated, the stored factor stays, and the disagreement at the newest date is reported.
		venue.Actions[2].Ratio = 0.5
		res, err = SyncAdjustments(ctx, env.Q, venue, env.Ins, 20*ormtest.AdjTestDay)
		if err != nil || len(res.Factors.Added) != 0 || res.Actions.Written != 1 {
			t.Fatalf("after a correction: %+v / %+v err=%v", res.Actions, res.Factors, err)
		}
		if len(res.Factors.Conflicts) != 1 || res.Factors.Conflicts[0].StartMS != 15*ormtest.AdjTestDay || !ormtest.AdjNear(res.Factors.Conflicts[0].Got.Share, 3) ||
			!ormtest.AdjNear(res.Factors.Conflicts[0].Stored.Share, 2.6) {
			t.Fatalf("conflicts = %+v", res.Factors.Conflicts)
		}
		if got := adjusttest.GetFactors(t, env.Q, 7); !reflect.DeepEqual(got, after) {
			t.Fatalf("a corrected action rewrote stored factors: %+v", got)
		}
	})
}

func TestSyncAdjFactorsLeavesDatesWithoutAStoredCloseForLater(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjSyncEnv(t, quest)
		ctx := context.Background()
		venue := &ormtest.AdjActionVenue{AdjVenueCalls: &ormtest.AdjVenueCalls{}, Actions: []*banexg.CorpAction{
			{Type: banexg.CorpSplit, ExTime: 13 * ormtest.AdjTestDay, Ratio: 2},
			{Type: banexg.CorpDividend, ExTime: 16 * ormtest.AdjTestDay, Cash: 0.5},
			{Type: banexg.CorpDividend, ExTime: 18 * ormtest.AdjTestDay, Cash: 0.2},
		}}
		// No bar at all.
		res, err := SyncAdjustments(ctx, env.Q, venue, env.Ins, 30*ormtest.AdjTestDay)
		if err != nil || len(res.Factors.Added) != 0 || !reflect.DeepEqual(res.Factors.Pending, []int64{13 * ormtest.AdjTestDay, 16 * ormtest.AdjTestDay, 18 * ormtest.AdjTestDay}) {
			t.Fatalf("without bars: %+v err=%v", res.Factors, err)
		}
		// Bars start on the first ex-date: there is still no close before it, and the later dates must wait
		// too, because a point cannot be inserted before a stored one afterwards.
		env.Days(13, 10.1, 10.2, 10, 9.6)
		res, err = SyncAdjustments(ctx, env.Q, venue, env.Ins, 30*ormtest.AdjTestDay)
		if err != nil || len(res.Factors.Added) != 0 || len(res.Factors.Pending) != 3 {
			t.Fatalf("bars from the ex-date on: %+v err=%v", res.Factors, err)
		}
		if got := adjusttest.GetFactors(t, env.Q, 7); len(got) != 0 {
			t.Fatalf("a factor was guessed: %+v", got)
		}
		// Bars reach back before the first ex-date, but day 15 was never downloaded: the close before the
		// second ex-date is not known to be the last one.
		env.Bars = ormtest.AdjTestBars(10, 19, 19.5, 20, 10.1, 10.2)
		env.Known = []orm.MSRange{{Start: 10 * ormtest.AdjTestDay, Stop: 15 * ormtest.AdjTestDay}}
		res, err = SyncAdjustments(ctx, env.Q, venue, env.Ins, 30*ormtest.AdjTestDay)
		if err != nil || !ormtest.AdjPointsNear(res.Factors.Added, []orm.AdjPoint{{StartMS: 13 * ormtest.AdjTestDay, Factor: 2, Share: 2}}) ||
			!reflect.DeepEqual(res.Factors.Pending, []int64{16 * ormtest.AdjTestDay, 18 * ormtest.AdjTestDay}) {
			t.Fatalf("with a gap before the second ex-date: %+v err=%v", res.Factors, err)
		}
		// The gap is downloaded and has a bar: the remaining dates are derived from the right closes.
		env.Days(10, 19, 19.5, 20, 10.1, 10.2, 10, 9.6, 9.8, 9.5)
		res, err = SyncAdjustments(ctx, env.Q, venue, env.Ins, 30*ormtest.AdjTestDay)
		want := []orm.AdjPoint{
			{StartMS: 16 * ormtest.AdjTestDay, Factor: 2 * 10 / 9.5, Share: 2},
			{StartMS: 18 * ormtest.AdjTestDay, Factor: 2 * 10 / 9.5 * 9.8 / 9.6, Share: 2},
		}
		if err != nil || !ormtest.AdjPointsNear(res.Factors.Added, want) || len(res.Factors.Pending) != 0 {
			t.Fatalf("after the download: %+v err=%v", res.Factors, err)
		}
	})
}

func TestMayTradeInKnowsClosedStretches(t *testing.T) {
	cal := ormtest.TestAShareCalendar(t, 20240101, 20240131, 20240101)
	ms := func(text string) int64 { return ormtest.TestCalMS(t, "Asia/Shanghai", text) }
	for name, tc := range map[string]struct {
		gap  orm.MSRange
		want bool
	}{
		"friday close to monday midnight": {orm.MSRange{Start: ms("2024-01-05 15:00"), Stop: ms("2024-01-08 00:00")}, false},
		"friday close to monday open":     {orm.MSRange{Start: ms("2024-01-05 15:00"), Stop: ms("2024-01-08 09:30")}, false},
		"into monday's session":           {orm.MSRange{Start: ms("2024-01-05 15:00"), Stop: ms("2024-01-08 09:31")}, true},
		"a whole trading day":             {orm.MSRange{Start: ms("2024-01-09 00:00"), Stop: ms("2024-01-10 00:00")}, true},
		"starts inside a session":         {orm.MSRange{Start: ms("2024-01-09 10:00"), Stop: ms("2024-01-09 10:01")}, true},
		"lunch break":                     {orm.MSRange{Start: ms("2024-01-09 11:30"), Stop: ms("2024-01-09 13:00")}, false},
		"a holiday":                       {orm.MSRange{Start: ms("2024-01-01 00:00"), Stop: ms("2024-01-02 00:00")}, false},
		"beyond what the calendar knows":  {orm.MSRange{Start: ms("2024-01-31 15:00"), Stop: ms("2024-02-03 00:00")}, true},
		"before what the calendar knows":  {orm.MSRange{Start: ms("2023-12-30 00:00"), Stop: ms("2024-01-01 00:00")}, true},
		"empty":                           {orm.MSRange{Start: ms("2024-01-09 10:00"), Stop: ms("2024-01-09 10:00")}, false},
	} {
		if got := mayTradeIn(cal, tc.gap); got != tc.want {
			t.Errorf("%s: mayTradeIn = %v, want %v", name, got, tc.want)
		}
	}
	// around the clock, and with no calendar at all, every undownloaded stretch may hold bars
	if !mayTradeIn(calendar.FullDay, orm.MSRange{Start: 1, Stop: 2}) || !mayTradeIn((*calendar.Calendar)(nil), orm.MSRange{Start: 1, Stop: 2}) {
		t.Fatal("a 24x7 calendar has closed stretches")
	}
}

// An ex-date on a Monday is derived on the weekend: the downloaded range ends at Friday's close, and the
// calendar knows that nothing trades until the ex-date.
func TestSyncAdjFactorsDerivesAcrossAClosedStretch(t *testing.T) {
	env := newAdjSyncEnv(t, false)
	ms := func(text string) int64 { return ormtest.TestCalMS(t, "Asia/Shanghai", text) }
	env.Ins = catalogtest.TestBindCalendar(env.Catalog, &orm.Instrument{ID: 9, Scope: "test", Asset: banexg.AssetStock, Kind: orm.KindSpot,
		Symbol: "600009", Base: "600009", Quote: "CNY"}, "TEST.XSHG", ormtest.TestAShareCalendar(t, 20240101, 20240131, 20240101))
	env.Bars = []*banexg.Kline{
		{Time: ms("2024-01-04 00:00"), Close: 19.5}, {Time: ms("2024-01-05 00:00"), Close: 20},
	}
	env.Known = []orm.MSRange{{Start: ms("2024-01-04 00:00"), Stop: ms("2024-01-05 15:00")}}
	venue := &ormtest.AdjActionVenue{AdjVenueCalls: &ormtest.AdjVenueCalls{}, Actions: []*banexg.CorpAction{
		{Type: banexg.CorpSplit, ExTime: ms("2024-01-08 00:00"), Ratio: 2},
		{Type: banexg.CorpDividend, ExTime: ms("2024-01-10 00:00"), Cash: 0.5},
	}}
	res, err := SyncAdjustments(context.Background(), env.Q, venue, env.Ins, ms("2024-01-12 00:00"))
	if err != nil || !ormtest.AdjPointsNear(res.Factors.Added, []orm.AdjPoint{{StartMS: ms("2024-01-08 00:00"), Factor: 2, Share: 2}}) ||
		!reflect.DeepEqual(res.Factors.Pending, []int64{ms("2024-01-10 00:00")}) {
		t.Fatalf("weekend sync = %+v err=%v", res.Factors, err)
	}
}

func TestSyncAdjFactorsPrefersVendorFactorsAndChecksThemAgainstActions(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjSyncEnv(t, quest)
		ctx := context.Background()
		env.Days(10, 10, 19.5, 20, 10, 10, 9.6, 9.7, 9.8, 9.9, 10)
		want := ormtest.AdjScenarios()[3].Points
		// A daily series that does not start at 1, like a venue whose factors start before our data.
		const level = 3.7
		daily := func(scale float64, fromDay, toDay int) []*banexg.AdjFactor {
			line := orm.NewFactorLine(7, want)
			var out []*banexg.AdjFactor
			for day := fromDay; day <= toDay; day++ {
				out = append(out, &banexg.AdjFactor{Time: int64(day) * ormtest.AdjTestDay, Factor: scale * line.At(int64(day)*ormtest.AdjTestDay).Factor})
			}
			return out
		}
		venue := &ormtest.AdjFactorVenue{AdjActionVenue: ormtest.AdjActionVenue{AdjVenueCalls: &ormtest.AdjVenueCalls{}, Actions: []*banexg.CorpAction{
			{Type: banexg.CorpDividend, ExTime: 11 * ormtest.AdjTestDay, Cash: 0.5},
			{Type: banexg.CorpSplit, ExTime: 13 * ormtest.AdjTestDay, Ratio: 2},
			{Type: banexg.CorpRights, ExTime: 15 * ormtest.AdjTestDay, Ratio: 0.3, Cash: 8},
		}}, Factors: daily(level, 10, 14)}

		// First sync: normalised to 1 before the first change, only change dates stored, shares from actions.
		res, err := SyncAdjustments(ctx, env.Q, venue, env.Ins, 14*ormtest.AdjTestDay)
		if err != nil {
			t.Fatal(err)
		}
		if res.Factors.Source != AdjSourceVendor || !ormtest.AdjPointsNear(res.Factors.Added, want[:2]) ||
			len(res.Factors.Mismatches)+len(res.Factors.Conflicts)+len(res.Factors.Pending) != 0 {
			t.Fatalf("first vendor sync = %+v", res.Factors)
		}
		stored := adjusttest.GetFactors(t, env.Q, 7)

		// Second sync. The venue now publishes its whole series at another level; only ratios matter, so the
		// line continues from the newest stored point and the venue is only asked from that point on.
		venue.Factors = daily(level*4, 10, 19)
		venue.FactorSince = nil
		res, err = SyncAdjustments(ctx, env.Q, venue, env.Ins, 19*ormtest.AdjTestDay)
		if err != nil || !ormtest.AdjPointsNear(res.Factors.Added, want[2:]) || len(res.Factors.Mismatches)+len(res.Factors.Conflicts) != 0 {
			t.Fatalf("second vendor sync = %+v err=%v", res.Factors, err)
		}
		if !reflect.DeepEqual(venue.FactorSince, []int64{13 * ormtest.AdjTestDay}) {
			t.Fatalf("venue was asked since %v, want once from the newest stored point", venue.FactorSince)
		}
		if after := adjusttest.GetFactors(t, env.Q, 7); len(after) != 3 || !reflect.DeepEqual(after[:2], stored) {
			t.Fatalf("stored points changed: %+v", after)
		}
		if !ormtest.AdjPointsNear(adjusttest.StoredPoints(t, env.Q, 7), want) {
			t.Fatalf("line = %+v, want %+v", adjusttest.StoredPoints(t, env.Q, 7), want)
		}
		// nothing new: nothing written
		if res, err = SyncAdjustments(ctx, env.Q, venue, env.Ins, 19*ormtest.AdjTestDay); err != nil || len(res.Factors.Added) != 0 {
			t.Fatalf("repeated vendor sync = %+v err=%v", res.Factors, err)
		}
	})
}

func TestSyncAdjFactorsReportsVendorDisagreements(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjSyncEnv(t, quest)
		ctx := context.Background()
		env.Days(10, 10, 19.5, 20, 10, 10, 9.6, 9.7, 9.8, 9.9, 10)
		at := func(day int, f float64) *banexg.AdjFactor {
			return &banexg.AdjFactor{Time: int64(day) * ormtest.AdjTestDay, Factor: f}
		}
		// The venue lists change dates only. Its factor for the dividend of day 11 is 1.08, the actions say
		// 10 / 9.5 = 1.0526: stored is the venue's, the difference is reported.
		venue := &ormtest.AdjFactorVenue{AdjActionVenue: ormtest.AdjActionVenue{AdjVenueCalls: &ormtest.AdjVenueCalls{}, Actions: []*banexg.CorpAction{
			{Type: banexg.CorpDividend, ExTime: 11 * ormtest.AdjTestDay, Cash: 0.5},
			{Type: banexg.CorpSplit, ExTime: 13 * ormtest.AdjTestDay, Ratio: 2},
		}}, Factors: []*banexg.AdjFactor{at(11, 1.08), at(13, 2.16)}}
		res, err := SyncAdjustments(ctx, env.Q, venue, env.Ins, 14*ormtest.AdjTestDay)
		if err != nil {
			t.Fatal(err)
		}
		want := []orm.AdjPoint{{StartMS: 11 * ormtest.AdjTestDay, Factor: 1.08, Share: 1}, {StartMS: 13 * ormtest.AdjTestDay, Factor: 2.16, Share: 2}}
		if !ormtest.AdjPointsNear(res.Factors.Added, want) {
			t.Fatalf("a change-point series starts at its first event: added %+v", res.Factors.Added)
		}
		if len(res.Factors.Mismatches) != 1 || res.Factors.Mismatches[0].StartMS != 11*ormtest.AdjTestDay ||
			!ormtest.AdjNear(res.Factors.Mismatches[0].Vendor, 1.08) || !ormtest.AdjNear(res.Factors.Mismatches[0].Derived, 10/9.5) {
			t.Fatalf("mismatches = %+v", res.Factors.Mismatches)
		}

		// An action the venue's factors do not reflect: the share factor follows the action, the price factor
		// stays the venue's, and the date is reported.
		venue.Actions = append(venue.Actions, &banexg.CorpAction{Type: banexg.CorpSplit, ExTime: 16 * ormtest.AdjTestDay, Ratio: 1.5})
		venue.Factors = append(venue.Factors, at(18, 2.4))
		res, err = SyncAdjustments(ctx, env.Q, venue, env.Ins, 19*ormtest.AdjTestDay)
		if err != nil {
			t.Fatal(err)
		}
		want = []orm.AdjPoint{{StartMS: 16 * ormtest.AdjTestDay, Factor: 2.16, Share: 3}, {StartMS: 18 * ormtest.AdjTestDay, Factor: 2.4, Share: 3}}
		if !ormtest.AdjPointsNear(res.Factors.Added, want) || len(res.Factors.Mismatches) != 1 || res.Factors.Mismatches[0].StartMS != 16*ormtest.AdjTestDay ||
			!ormtest.AdjNear(res.Factors.Mismatches[0].Vendor, 1) || !ormtest.AdjNear(res.Factors.Mismatches[0].Derived, 1.5) {
			t.Fatalf("unreflected action: %+v", res.Factors)
		}
		stored := adjusttest.GetFactors(t, env.Q, 7)

		// The venue restates an old value. Its answer no longer has the newest stored date, so its history is
		// asked for; the stored point that disagrees is kept and reported, and the line still continues.
		venue.Factors = []*banexg.AdjFactor{at(11, 1.2), at(13, 2.16), at(17, 2.4), at(19, 2.64)}
		venue.FactorSince = nil
		res, err = SyncAdjustments(ctx, env.Q, venue, env.Ins, 19*ormtest.AdjTestDay)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(venue.FactorSince, []int64{18 * ormtest.AdjTestDay, 0}) {
			t.Fatalf("venue was asked since %v, want the window and then its history", venue.FactorSince)
		}
		// day 11 has another value, and the change stored on day 18 is now dated day 17
		if len(res.Factors.Conflicts) != 2 || res.Factors.Conflicts[0].StartMS != 11*ormtest.AdjTestDay || !ormtest.AdjNear(res.Factors.Conflicts[0].Stored.Factor, 1.08) ||
			!ormtest.AdjNear(res.Factors.Conflicts[0].Got.Factor, 1.2) || res.Factors.Conflicts[1].StartMS != 17*ormtest.AdjTestDay ||
			!ormtest.AdjNear(res.Factors.Conflicts[1].Stored.Factor, 2.16) || !ormtest.AdjNear(res.Factors.Conflicts[1].Got.Factor, 2.4) {
			t.Fatalf("conflicts = %+v", res.Factors.Conflicts)
		}
		if !ormtest.AdjPointsNear(res.Factors.Added, []orm.AdjPoint{{StartMS: 19 * ormtest.AdjTestDay, Factor: 2.64, Share: 3}}) {
			t.Fatalf("added after a restatement = %+v", res.Factors.Added)
		}
		if after := adjusttest.GetFactors(t, env.Q, 7); len(after) != 5 || !reflect.DeepEqual(after[:4], stored) {
			t.Fatalf("a restatement rewrote stored points: %+v", after)
		}
	})
}

func TestSyncAdjFactorsWaitsForTheVendorToPublishAnExDate(t *testing.T) {
	env := newAdjSyncEnv(t, true)
	ctx := context.Background()
	env.Days(10, 19, 19.5, 20, 10.1, 10.2)
	venue := &ormtest.AdjFactorVenue{AdjActionVenue: ormtest.AdjActionVenue{AdjVenueCalls: &ormtest.AdjVenueCalls{}, Actions: []*banexg.CorpAction{
		{Type: banexg.CorpSplit, ExTime: 13 * ormtest.AdjTestDay, Ratio: 2},
	}}, Factors: []*banexg.AdjFactor{{Time: 10 * ormtest.AdjTestDay, Factor: 5}, {Time: 11 * ormtest.AdjTestDay, Factor: 5}, {Time: 12 * ormtest.AdjTestDay, Factor: 5}}}
	// The venue's series ends on day 12: a share-only point on day 13 could never get its price factor later.
	res, err := SyncAdjustments(ctx, env.Q, venue, env.Ins, 14*ormtest.AdjTestDay)
	if err != nil || len(res.Factors.Added) != 0 || !reflect.DeepEqual(res.Factors.Pending, []int64{13 * ormtest.AdjTestDay}) {
		t.Fatalf("before the venue publishes: %+v err=%v", res.Factors, err)
	}
	if len(env.Db.Factors)+len(env.Db.PendingFactors) != 0 {
		t.Fatal("a point was written for a date the venue has not published")
	}
	venue.Factors = append(venue.Factors, &banexg.AdjFactor{Time: 13 * ormtest.AdjTestDay, Factor: 10})
	res, err = SyncAdjustments(ctx, env.Q, venue, env.Ins, 14*ormtest.AdjTestDay)
	if err != nil || !ormtest.AdjPointsNear(res.Factors.Added, []orm.AdjPoint{{StartMS: 13 * ormtest.AdjTestDay, Factor: 2, Share: 2}}) {
		t.Fatalf("after the venue publishes: %+v err=%v", res.Factors, err)
	}
}

func TestSyncAdjustmentsVenueFailuresLeaveStoredDataUntouched(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjSyncEnv(t, quest)
		ctx := context.Background()
		env.Days(10, 19, 19.5, 20, 10.1, 10.2, 10, 9.6)
		good := &ormtest.AdjFactorVenue{AdjActionVenue: ormtest.AdjActionVenue{AdjVenueCalls: &ormtest.AdjVenueCalls{}, Actions: []*banexg.CorpAction{
			{Type: banexg.CorpSplit, ExTime: 13 * ormtest.AdjTestDay, Ratio: 2},
		}}, Factors: []*banexg.AdjFactor{{Time: 10 * ormtest.AdjTestDay, Factor: 1}, {Time: 13 * ormtest.AdjTestDay, Factor: 2}, {Time: 14 * ormtest.AdjTestDay, Factor: 2}}}
		if _, err := SyncAdjustments(ctx, env.Q, good, env.Ins, 14*ormtest.AdjTestDay); err != nil {
			t.Fatal(err)
		}
		actions, factors, statements := adjusttest.ListActions(t, env.Q, 7, 0, 0), adjusttest.GetFactors(t, env.Q, 7), len(env.Db.Log)
		unchanged := func(step string) {
			t.Helper()
			if len(env.Db.Log) != statements || !reflect.DeepEqual(adjusttest.ListActions(t, env.Q, 7, 0, 0), actions) || !reflect.DeepEqual(adjusttest.GetFactors(t, env.Q, 7), factors) {
				t.Fatalf("%s changed stored data: log=%v", step, env.Db.Log[statements:])
			}
		}
		network := errs.NewMsg(errs.CodeNetFail, "connection reset")
		unsupported := errs.NewMsg(errs.CodeNotSupport, "no adjustment data for this asset")

		// corporate actions fail
		bad := *good
		bad.AdjActionVenue.Err = network
		factorCalls := good.FactorCalls // the copy shares the call counters
		if _, err := SyncAdjustments(ctx, env.Q, &bad, env.Ins, 20*ormtest.AdjTestDay); err == nil || err.Code != errs.CodeNetFail {
			t.Fatalf("network error on actions: %v", err)
		}
		unchanged("a network error on actions")
		if good.FactorCalls != factorCalls {
			t.Fatal("factors were synced although the actions could not be downloaded")
		}
		// factors fail, with new data waiting on the venue
		bad = *good
		bad.Factors = append(append([]*banexg.AdjFactor(nil), good.Factors...), &banexg.AdjFactor{Time: 16 * ormtest.AdjTestDay, Factor: 2.2})
		for _, failure := range []*errs.Error{network, unsupported} {
			bad.FactorErr = failure
			if _, err := SyncAdjustments(ctx, env.Q, &bad, env.Ins, 20*ormtest.AdjTestDay); err == nil || err.Code != failure.Code {
				t.Fatalf("factor failure %v: got %v", failure, err)
			}
			unchanged("a failing factor download")
		}
		// The venue answers "not supported" for the actions of this instrument but has factors: the factors
		// are used, the stored actions stay.
		bad.FactorErr = nil
		bad.AdjActionVenue.Err = unsupported
		res, err := SyncAdjustments(ctx, env.Q, &bad, env.Ins, 20*ormtest.AdjTestDay)
		if err != nil || res.Actions != nil || !ormtest.AdjPointsNear(res.Factors.Added, []orm.AdjPoint{{StartMS: 16 * ormtest.AdjTestDay, Factor: 2.2, Share: 2}}) {
			t.Fatalf("factors without actions: %+v err=%v", res, err)
		}
		if got := adjusttest.ListActions(t, env.Q, 7, 0, 0); !reflect.DeepEqual(got, actions) {
			t.Fatalf("stored actions changed: %+v", got)
		}
		factors, statements = adjusttest.GetFactors(t, env.Q, 7), len(env.Db.Log)

		// a venue with neither capability
		bare := &ormtest.AdjBareVenue{}
		if _, err := SyncCorpActions(ctx, env.Q, bare, env.Ins, 0, 0); err == nil || err.Code != errs.CodeNotSupport {
			t.Fatalf("venue without corporate actions: %v", err)
		}
		if _, err := SyncAdjustments(ctx, env.Q, bare, env.Ins, 20*ormtest.AdjTestDay); err == nil || err.Code != errs.CodeNotSupport {
			t.Fatalf("venue without adjustment data: %v", err)
		}
		unchanged("a venue without capabilities")
		// an action-only venue that fails
		only := &ormtest.AdjActionVenue{AdjVenueCalls: &ormtest.AdjVenueCalls{}, Err: unsupported}
		if _, err := SyncAdjustments(ctx, env.Q, only, env.Ins, 20*ormtest.AdjTestDay); err == nil || err.Code != errs.CodeNotSupport {
			t.Fatalf("action-only venue that does not support the instrument: %v", err)
		}
		unchanged("an unsupported instrument")

		// a database failure while reading bars is an error, not a guess
		oldBars := storage.Attached[adjSyncHooks](env.Storage).DailyBars
		storage.Attached[adjSyncHooks](env.Storage).DailyBars = func(context.Context, *storage.Queries, *orm.Instrument, int64) ([]*banexg.Kline, *errs.Error) {
			return nil, errs.New(core.ErrDbReadFail, errors.New("bars unavailable"))
		}
		defer func() { storage.Attached[adjSyncHooks](env.Storage).DailyBars = oldBars }()
		derive := &ormtest.AdjActionVenue{AdjVenueCalls: &ormtest.AdjVenueCalls{}, Actions: []*banexg.CorpAction{
			{Type: banexg.CorpDividend, ExTime: 17 * ormtest.AdjTestDay, Cash: 0.1},
		}}
		if _, err := SyncAdjFactors(ctx, env.Q, derive, env.Ins, 20*ormtest.AdjTestDay); err != nil {
			t.Fatalf("nothing to derive must not read bars: %v", err)
		}
		if _, err := SyncAdjustments(ctx, env.Q, derive, env.Ins, 20*ormtest.AdjTestDay); err == nil || err.Code != core.ErrDbReadFail {
			t.Fatalf("bar read failure: %v", err)
		}
		if got := adjusttest.GetFactors(t, env.Q, 7); !reflect.DeepEqual(got, factors) {
			t.Fatalf("factors changed after a failed derivation: %+v", got)
		}
	})
}

func TestSyncAdjFactorsRejectsContinuousSeries(t *testing.T) {
	env := newAdjSyncEnv(t, false)
	if _, err := adjust.On(env.Q).AddAdjFactors(context.Background(), []adjust.AddAdjFactorsParams{{Sid: 7, SubID: 11, StartMs: ormtest.AdjTestDay, Factor: 1}}); err != nil {
		t.Fatal(err)
	}
	venue := &ormtest.AdjActionVenue{AdjVenueCalls: &ormtest.AdjVenueCalls{}}
	if _, err := SyncAdjFactors(context.Background(), env.Q, venue, env.Ins, 20*ormtest.AdjTestDay); err == nil || err.Code != errs.CodeParamInvalid {
		t.Fatalf("roll table synced as corporate actions: %v", err)
	}
	if _, err := SyncAdjFactors(context.Background(), env.Q, venue, nil, 0); err == nil {
		t.Fatal("nil instrument accepted")
	}
	if math.IsNaN(shareStep(nil)) || shareStep(nil) != 1 {
		t.Fatal("no actions must leave the share factor unchanged")
	}
}
