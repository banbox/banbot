package orm

import (
	"context"
	"testing"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type rollFakeEnv struct {
	*adjTestEnv
	cal  *calendar.Calendar
	cont *Instrument
	days []int64
	bars map[int32][]RollBar
}

// newRollFakeEnv builds a catalog with the continuous instrument 100 and contracts, and serves their daily bars
// from memory (the bar tables are not part of the fake database).
func newRollFakeEnv(t *testing.T, quest bool) *rollFakeEnv {
	t.Helper()
	env := &rollFakeEnv{adjTestEnv: newAdjTestEnv(t, quest, 5), cal: rollCal(t), days: rollDays(t, 40), bars: map[int32][]RollBar{}}
	old := rollReadBars
	rollReadBars = func(_ context.Context, _ *Queries, ins *Instrument, endMS int64) ([]RollBar, *errs.Error) {
		var out []RollBar
		for _, b := range env.bars[ins.ID] {
			if b.DayMS < endMS {
				out = append(out, b)
			}
		}
		return out, nil
	}
	t.Cleanup(func() { rollReadBars = old })
	env.cont = testBindCalendar(env.catalog, &Instrument{ID: 100, Scope: "XR", Asset: banexg.AssetFuture, Kind: KindFuture,
		Symbol: "rb", Product: "rb", Combined: true, Quote: "CNY"}, "XR-cal", env.cal)
	return env
}

func (e *rollFakeEnv) contract(id int32, symbol, expiry string) *Instrument {
	ins := rollIns(id, symbol, expiry)
	ins.Asset = banexg.AssetFuture
	return testBindCalendar(e.catalog, ins, "XR-cal", e.cal)
}

func (e *rollFakeEnv) put(ins *Instrument, from int, vals ...[3]float64) {
	e.bars[ins.ID] = append(e.bars[ins.ID], rollBars(e.days, from, vals...)...)
}

func (e *rollFakeEnv) stored(t *testing.T) []AdjPoint {
	t.Helper()
	return storedPoints(t, e.q, 100)
}

func samePoints(got, want []AdjPoint) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range want {
		if got[i].StartMS != want[i].StartMS || got[i].SubID != want[i].SubID || !adjNear(got[i].Factor, want[i].Factor) {
			return false
		}
	}
	return true
}

func TestSyncRollTableIncrementalConflictAndMappedContract(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newRollFakeEnv(t, quest)
		ctx, q := context.Background(), env.q
		a, b := env.contract(1, "rb2403", "2024-03-29"), env.contract(2, "rb2405", "2024-05-15")
		if got := env.catalog.ContractsOf(env.cont); len(got) != 2 || got[0] != a || got[1] != b {
			t.Fatalf("contracts = %v", got)
		}
		// an unrelated product, another scope and an expired-and-removed contract are not contracts of rb
		other := rollIns(50, "hc2405", "2024-05-15")
		other.Product, other.Asset = "hc", banexg.AssetFuture
		_ = env.catalog.CacheChecked(other)

		// A all along, B overtakes on day 5
		env.put(a, 0, rollConst(10, 100, 100, 100)...)
		env.put(b, 0, append(rollConst(5, 110, 10, 10), rollConst(5, 110, 300, 300)...)...)
		if _, err := q.SyncRollTable(ctx, env.cont, RollRule{Kind: RollKindVenue}); err == nil {
			t.Fatal("kind venue must be synced with SyncRollTableFromVenue")
		}
		if _, err := q.SyncRollTable(ctx, a, RollRule{}); err == nil {
			t.Fatal("an ordinary contract has no roll table")
		}
		res, err := q.SyncRollTable(ctx, env.cont, RollRule{})
		if err != nil {
			t.Fatal(err)
		}
		want := []AdjPoint{
			{StartMS: rollOpen(t, env.days[0]), Factor: 1, SubID: 1},
			{StartMS: rollOpen(t, env.days[6]), Factor: 100.0 / 110, SubID: 2},
		}
		if res.Contracts != 2 || res.ThroughMS != env.days[9] || !samePoints(res.Added, want) || len(res.Conflicts) != 0 || len(res.Switches) != 2 {
			t.Fatalf("first sync = %+v", res)
		}
		if got := env.stored(t); !samePoints(got, want) || got[0].Share != 1 {
			t.Fatalf("stored = %+v", got)
		}
		// idempotent
		if res, err = q.SyncRollTable(ctx, env.cont, RollRule{}); err != nil || len(res.Added) != 0 || len(res.Conflicts) != 0 {
			t.Fatalf("second sync = %+v err=%v", res, err)
		}

		// the contract in effect
		for _, c := range []struct {
			at   int64
			want *Instrument
			ok   bool
		}{
			{rollOpen(t, env.days[0]) - 1, nil, false},
			{rollOpen(t, env.days[0]), a, true},
			{rollOpen(t, env.days[6]) - 1, a, true},
			{rollOpen(t, env.days[6]), b, true},
			{rollOpen(t, env.days[30]), b, true},
		} {
			if got, ok := q.MappedContract(ctx, env.cont, c.at); ok != c.ok || got != c.want {
				t.Fatalf("MappedContract(%d) = %v, %v", c.at, got, ok)
			}
		}
		if got, ok := q.MappedContract(ctx, a, 0); !ok || got != a {
			t.Fatal("an ordinary instrument maps to itself")
		}

		// new data: a new contract C leads from day 12, B keeps its lead until then; only the new point is written
		c := env.contract(3, "rb2407", "2024-07-15")
		env.put(a, 10, rollConst(5, 100, 100, 100)...)
		env.put(b, 10, rollConst(5, 110, 300, 300)...)
		env.put(c, 8, rollConst(2, 120, 5, 5)...)
		env.put(c, 10, [3]float64{120, 10, 10}, [3]float64{121, 20, 20}, [3]float64{121, 400, 400}, [3]float64{122, 400, 400}, [3]float64{123, 400, 400})
		if res, err = q.SyncRollTable(ctx, env.cont, RollRule{}); err != nil {
			t.Fatal(err)
		}
		third := AdjPoint{StartMS: rollOpen(t, env.days[13]), Factor: 100.0 / 110 * 110 / 121, SubID: 3}
		if !samePoints(res.Added, []AdjPoint{third}) || len(res.Conflicts) != 0 || res.Switches[0].DecisionMS != env.days[12] {
			t.Fatalf("incremental sync = %+v", res)
		}
		want = append(want, third)
		if got := env.stored(t); !samePoints(got, want) {
			t.Fatalf("stored = %+v", got)
		}
		if got, ok := q.MappedContract(ctx, env.cont, rollOpen(t, env.days[14])); !ok || got != c {
			t.Fatalf("MappedContract after the third roll = %v", got)
		}
		if res, err = q.SyncRollTable(ctx, env.cont, RollRule{}); err != nil || len(res.Added) != 0 {
			t.Fatalf("repeat = %+v err=%v", res, err)
		}

		// a stored point that disagrees is kept and reported; points after it continue the stored factors
		if _, err := q.AddAdjFactors(ctx, []AddAdjFactorsParams{{Sid: 100, SubID: 3, StartMs: third.StartMS, Factor: 0.5, Share: 1}}); err != nil {
			t.Fatal(err)
		}
		if res, err = q.SyncRollTable(ctx, env.cont, RollRule{}); err != nil || len(res.Added) != 0 || len(res.Conflicts) == 0 {
			t.Fatalf("conflicting table = %+v err=%v", res, err)
		}
		hit := false
		for _, cf := range res.Conflicts {
			if cf.StartMS == third.StartMS && cf.Stored.Factor == 0.5 && adjNear(cf.Got.Factor, third.Factor) && cf.Got.SubID == 3 {
				hit = true
			}
		}
		if !hit {
			t.Fatalf("conflicts = %+v", res.Conflicts)
		}
		if got := env.stored(t); got[2].Factor != 0.5 {
			t.Fatalf("a conflict rewrote the stored point: %+v", got)
		}
		// D takes over from C on day 16: the new factor is rebased on the stored 0.5
		d := env.contract(4, "rb2409", "2024-09-13")
		env.put(a, 15, rollConst(5, 100, 100, 100)...)
		env.put(b, 15, rollConst(5, 110, 300, 300)...)
		env.put(c, 15, rollConst(5, 125, 400, 400)...)
		env.put(d, 15, [3]float64{130, 900, 900}, [3]float64{131, 900, 900}, [3]float64{132, 900, 900}, [3]float64{133, 900, 900}, [3]float64{134, 900, 900})
		env.put(c, 13, rollConst(2, 121, 400, 400)...)
		if res, err = q.SyncRollTable(ctx, env.cont, RollRule{}); err != nil {
			t.Fatal(err)
		}
		if len(res.Added) != 1 || res.Added[0].SubID != 4 || !adjNear(res.Added[0].Factor, 0.5*125/130) {
			t.Fatalf("rebased sync = %+v", res)
		}
	})
}

type rollFakeVenue struct {
	main  *banexg.Market
	calls int
	err   *errs.Error
}

func (v *rollFakeVenue) FetchContracts(string, map[string]interface{}) ([]*banexg.Market, *errs.Error) {
	return nil, nil
}

func (v *rollFakeVenue) FetchMainContract(string, map[string]interface{}) (*banexg.Market, *errs.Error) {
	v.calls++
	return v.main, v.err
}

func TestSyncRollTableFromVenue(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newRollFakeEnv(t, quest)
		ctx, q := context.Background(), env.q
		a, b := env.contract(1, "rb2403", "2024-03-29"), env.contract(2, "rb2405", "2024-05-15")
		venue := &rollFakeVenue{main: &banexg.Market{Symbol: "rb2403"}}
		// no bars and no table: nothing to anchor a point on
		if res, err := q.SyncRollTableFromVenue(ctx, env.cont, venue, nil); err != nil || len(res.Added) != 0 {
			t.Fatalf("empty = %+v err=%v", res, err)
		}
		env.put(a, 0, rollConst(8, 100, 100, 100)...)
		env.put(b, 0, rollConst(8, 110, 10, 10)...)
		// the table is derived locally first (A), then the venue still names A
		res, err := q.SyncRollTableFromVenue(ctx, env.cont, venue, nil)
		if err != nil || len(res.Added) != 1 || res.Added[0].SubID != 1 || venue.calls != 1 {
			t.Fatalf("first = %+v err=%v calls=%d", res, err, venue.calls)
		}
		// the venue moves to B: one point after the newest bar day (days[7] -> days[8] open), factor from the closes of day 7
		venue.main = &banexg.Market{Symbol: "rb2405"}
		if res, err = q.SyncRollTableFromVenue(ctx, env.cont, venue, nil); err != nil {
			t.Fatal(err)
		}
		want := AdjPoint{StartMS: rollOpen(t, env.days[8]), Factor: 100.0 / 110, SubID: 2}
		if len(res.Added) != 1 || !samePoints(res.Added, []AdjPoint{want}) || res.Switches[0].Reason != RollReasonVenue {
			t.Fatalf("venue roll = %+v", res)
		}
		if res, err = q.SyncRollTableFromVenue(ctx, env.cont, venue, nil); err != nil || len(res.Added) != 0 {
			t.Fatalf("repeat = %+v err=%v", res, err)
		}
		if got := env.stored(t); !samePoints(got, []AdjPoint{{StartMS: rollOpen(t, env.days[0]), Factor: 1, SubID: 1}, want}) {
			t.Fatalf("stored = %+v", got)
		}
		// a contract without a common trading day gets step 1 and says so
		c := env.contract(3, "rb2407", "2024-07-15")
		env.put(c, 10, rollConst(2, 140, 5, 5)...)
		env.put(b, 8, rollConst(2, 111, 10, 10)...)
		venue.main = &banexg.Market{Symbol: "rb2407"}
		if res, err = q.SyncRollTableFromVenue(ctx, env.cont, venue, nil); err != nil || len(res.Added) != 1 ||
			res.Switches[0].Reason != RollReasonVenueNoClose || !adjNear(res.Added[0].Factor, want.Factor) || res.Added[0].StartMS != rollOpen(t, env.days[12]) {
			t.Fatalf("no common day = %+v err=%v", res, err)
		}
		// an unknown main contract and a venue error write nothing
		venue.main = &banexg.Market{Symbol: "rb9999"}
		if _, err = q.SyncRollTableFromVenue(ctx, env.cont, venue, nil); err == nil {
			t.Fatal("a main contract outside the catalog must be an error")
		}
		venue.main, venue.err = nil, errs.NewMsg(errs.CodeNotSupport, "no")
		if _, err = q.SyncRollTableFromVenue(ctx, env.cont, venue, nil); err == nil {
			t.Fatal("the venue error must be returned")
		}
		if len(env.stored(t)) != 3 {
			t.Fatalf("stored = %+v", env.stored(t))
		}
	})
}

func TestSyncRollsAfterDownloadHook(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newRollFakeEnv(t, quest)
		ctx, q := context.Background(), env.q
		a, b := env.contract(1, "rb2403", "2024-03-29"), env.contract(2, "rb2405", "2024-05-15")
		env.put(a, 0, rollConst(6, 100, 100, 100)...)
		env.put(b, 0, rollConst(6, 110, 10, 10)...)

		// a live run never syncs here: data/live_roll_sync.go is the only writer (all contracts' bars in)
		opts := q.klineRuntimeOptions()
		opts.Live = true
		syncRollsAfterDownload(ctx, q.WithKlineRuntimeOptions(opts), a, 1000)
		if got := env.stored(t); len(got) != 0 {
			t.Fatalf("the live run wrote a roll table from the download hook: %+v", got)
		}
		opts.Live = false
		q = q.WithKlineRuntimeOptions(opts)
		// a download of a contract extends the table of its continuous instrument
		syncRollsAfterDownload(ctx, q, a, 1000)
		if got := env.stored(t); len(got) != 1 || got[0].SubID != 1 {
			t.Fatalf("stored after the hook = %+v", got)
		}
		// throttled like the adjustment sync
		env.put(b, 6, rollConst(4, 110, 500, 500)...)
		env.put(a, 6, rollConst(4, 100, 100, 100)...)
		syncRollsAfterDownload(ctx, q, b, 2000)
		if got := env.stored(t); len(got) != 1 {
			t.Fatalf("a throttled hook wrote: %+v", got)
		}
		// after the interval, with the rule of the catalog (calendar: the nearest expiry never changes here)
		env.catalog.SetRollRules(func(ins *Instrument) RollRule {
			if ins.ID != 100 {
				t.Fatalf("rule asked for %d", ins.ID)
			}
			return RollRule{LeadDays: 2}
		})
		syncRollsAfterDownload(ctx, q, env.cont, 1000+adjSyncEveryMS+1)
		if got := env.stored(t); len(got) != 2 || got[1].SubID != 2 || got[1].StartMS != rollOpen(t, env.days[8]) {
			t.Fatalf("stored after the second hook = %+v", got)
		}
		// a Combined instrument whose line is a corporate-action line is left alone
		other := testBindCalendar(env.catalog, &Instrument{ID: 101, Scope: "XR", Asset: banexg.AssetFuture, Kind: KindFuture,
			Symbol: "rb-adj", Product: "rb", Combined: true}, "XR-cal", env.cal)
		if _, err := q.AddAdjFactors(ctx, []AddAdjFactorsParams{{Sid: 101, StartMs: 5, Factor: 2, Share: 2}}); err != nil {
			t.Fatal(err)
		}
		syncRollsAfterDownload(ctx, q, other, 10*adjSyncEveryMS)
		if got := storedPoints(t, q, 101); len(got) != 1 {
			t.Fatalf("an adjustment line was changed: %+v", got)
		}
		// an instrument that is not a future does nothing
		syncRollsAfterDownload(ctx, q, env.instrument(t, 7, "stock"), 20*adjSyncEveryMS)
	})
}

// The stored factor of a roll steps by old close / new close, so the event's PriceRatio (what a level of the old
// contract is multiplied by) is new close / old close: a stop 5% below A's close of 100 stays 5% below B's close
// of 110 (95 * 1.1 = 104.5).
func TestRollEventPriceRatioIsNewCloseOverOldClose(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newRollFakeEnv(t, quest)
		ctx, q := context.Background(), env.q
		a, b := env.contract(1, "rb2403", "2024-03-29"), env.contract(2, "rb2405", "2024-05-15")
		env.put(a, 0, rollConst(10, 100, 100, 100)...)
		env.put(b, 0, append(rollConst(5, 110, 10, 10), rollConst(5, 110, 300, 300)...)...)
		if _, err := q.SyncRollTable(ctx, env.cont, RollRule{}); err != nil {
			t.Fatal(err)
		}
		line, err := q.GetFactorLine(ctx, env.cont.ID)
		if err != nil {
			t.Fatal(err)
		}
		rollMS := rollOpen(t, env.days[6])
		evt := line.EventAt(env.cont, rollMS)
		if evt == nil || evt.Kind != AdjEventRoll || !adjNear(evt.Factor, 100.0/110) || !adjNear(evt.PriceRatio, 110.0/100) {
			t.Fatalf("roll event = %+v", evt)
		}
		stop := 95.0 // 5% below A's close of 100
		if got := stop * evt.PriceRatio; !adjNear(got, 104.5) || !adjNear(got/110, stop/100) {
			t.Fatalf("a level of 95 on A is %v on B, want 104.5 (5%% below 110)", got)
		}
	})
}

// The download hook never follows the venue's main contract: it seeds an empty table with the lead rule and
// leaves a table that already has points to the live sync.
func TestSyncRollsAfterDownloadHookVenueRuleSeedsEmptyTableOnly(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newRollFakeEnv(t, quest)
		ctx := context.Background()
		opts := env.q.klineRuntimeOptions()
		opts.Live = false
		q := env.q.WithKlineRuntimeOptions(opts)
		a, b := env.contract(1, "rb2403", "2024-03-29"), env.contract(2, "rb2405", "2024-05-15")
		env.put(a, 0, rollConst(6, 100, 100, 100)...)
		env.put(b, 0, rollConst(6, 110, 10, 10)...)
		env.catalog.SetRollRules(func(*Instrument) RollRule { return RollRule{Kind: RollKindVenue} })
		syncRollsAfterDownload(ctx, q, a, 1000)
		if got := env.stored(t); len(got) != 1 || got[0].SubID != 1 {
			t.Fatalf("the empty table was not seeded: %+v", got)
		}
		env.put(a, 6, rollConst(4, 100, 100, 100)...)
		env.put(b, 6, rollConst(4, 110, 500, 500)...)
		syncRollsAfterDownload(ctx, q, b, 1000+adjSyncEveryMS+1)
		if got := env.stored(t); len(got) != 1 {
			t.Fatalf("the hook extended a venue-rule table: %+v", got)
		}
	})
}

// RollInputGaps names the contracts that traded by the day but have no daily bar of it stored: what the live
// driver must wait for (or download) before it syncs the table of the day.
func TestRollInputGapsListsContractsWithoutTheDaysBar(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newRollFakeEnv(t, quest)
		a, b := env.contract(1, "rb2403", "2024-03-29"), env.contract(2, "rb2405", "2024-05-15")
		old := rollHasBar
		rollHasBar = func(_ context.Context, _ *Queries, ins *Instrument, dayMS int64) (bool, *errs.Error) {
			for _, bar := range env.bars[ins.ID] {
				if bar.DayMS == dayMS {
					return true, nil
				}
			}
			return false, nil
		}
		t.Cleanup(func() { rollHasBar = old })
		env.put(a, 0, rollConst(10, 100, 100, 100)...)
		env.put(b, 0, rollConst(9, 110, 10, 10)...) // B lacks the 10th day
		day := env.days[9]
		gaps, err := env.q.RollInputGaps(context.Background(), env.cont, day)
		if err != nil || len(gaps) != 1 || gaps[0] != b {
			t.Fatalf("gaps = %v, err = %v", gaps, err)
		}
		// a contract that expired before the day is not waited for
		a.Expiry = day - 1
		b.Expiry = 0
		env.put(b, 9, rollConst(1, 110, 10, 10)...)
		if gaps, err = env.q.RollInputGaps(context.Background(), env.cont, day); err != nil || len(gaps) != 0 {
			t.Fatalf("gaps after the contracts caught up: %v, err = %v", gaps, err)
		}
	})
}
