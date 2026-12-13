package download

import (
	"context"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/adjust/adjusttest"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// newRollFakeEnv builds a catalog with the continuous instrument 100 and contracts, and serves their daily bars
// from memory (the bar tables are not part of the fake database).
func newRollFakeEnv(t *testing.T, quest bool) *adjusttest.RollFakeEnv {
	t.Helper()
	env := &adjusttest.RollFakeEnv{AdjTestEnv: adjusttest.NewAdjTestEnv(t, quest, 5), Cal: ormtest.RollCal(t), Days: ormtest.RollDays(t, 40), Bars: map[int32][]orm.RollBar{}}
	storage.Attached[rollHooks](env.Storage).ReadBars = func(_ context.Context, _ *storage.Queries, ins *orm.Instrument, endMS int64) ([]orm.RollBar, *errs.Error) {
		var out []orm.RollBar
		for _, b := range env.Bars[ins.ID] {
			if b.DayMS < endMS {
				out = append(out, b)
			}
		}
		return out, nil
	}
	env.Cont = catalogtest.TestBindCalendar(env.Catalog, &orm.Instrument{ID: 100, Scope: "XR", Asset: banexg.AssetFuture, Kind: orm.KindFuture,
		Symbol: "rb", Product: "rb", Combined: true, Quote: "CNY"}, "XR-cal", env.Cal)
	return env
}

func TestSyncRollTableIncrementalConflictAndMappedContract(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := newRollFakeEnv(t, quest)
		ctx, q := context.Background(), env.Q
		a, b := env.Contract(1, "rb2403", "2024-03-29"), env.Contract(2, "rb2405", "2024-05-15")
		if got := env.Catalog.ContractsOf(env.Cont); len(got) != 2 || got[0] != a || got[1] != b {
			t.Fatalf("contracts = %v", got)
		}
		// an unrelated product, another scope and an expired-and-removed contract are not contracts of rb
		other := ormtest.RollIns(50, "hc2405", "2024-05-15")
		other.Product, other.Asset = "hc", banexg.AssetFuture
		_ = env.Catalog.CacheChecked(other)

		// A all along, B overtakes on day 5
		env.Put(a, 0, ormtest.RollConst(10, 100, 100, 100)...)
		env.Put(b, 0, append(ormtest.RollConst(5, 110, 10, 10), ormtest.RollConst(5, 110, 300, 300)...)...)
		if _, err := On(q).SyncRollTable(ctx, env.Cont, orm.RollRule{Kind: orm.RollKindVenue}); err == nil {
			t.Fatal("kind venue must be synced with SyncRollTableFromVenue")
		}
		if _, err := On(q).SyncRollTable(ctx, a, orm.RollRule{}); err == nil {
			t.Fatal("an ordinary contract has no roll table")
		}
		res, err := On(q).SyncRollTable(ctx, env.Cont, orm.RollRule{})
		if err != nil {
			t.Fatal(err)
		}
		want := []orm.AdjPoint{
			{StartMS: ormtest.RollOpen(t, env.Days[0]), Factor: 1, SubID: 1},
			{StartMS: ormtest.RollOpen(t, env.Days[6]), Factor: 100.0 / 110, SubID: 2},
		}
		if res.Contracts != 2 || res.ThroughMS != env.Days[9] || !ormtest.SamePoints(res.Added, want) || len(res.Conflicts) != 0 || len(res.Switches) != 2 {
			t.Fatalf("first sync = %+v", res)
		}
		if got := env.Stored(t); !ormtest.SamePoints(got, want) || got[0].Share != 1 {
			t.Fatalf("stored = %+v", got)
		}
		// idempotent
		if res, err = On(q).SyncRollTable(ctx, env.Cont, orm.RollRule{}); err != nil || len(res.Added) != 0 || len(res.Conflicts) != 0 {
			t.Fatalf("second sync = %+v err=%v", res, err)
		}

		// the contract in effect
		for _, c := range []struct {
			at   int64
			want *orm.Instrument
			ok   bool
		}{
			{ormtest.RollOpen(t, env.Days[0]) - 1, nil, false},
			{ormtest.RollOpen(t, env.Days[0]), a, true},
			{ormtest.RollOpen(t, env.Days[6]) - 1, a, true},
			{ormtest.RollOpen(t, env.Days[6]), b, true},
			{ormtest.RollOpen(t, env.Days[30]), b, true},
		} {
			if got, ok := On(q).MappedContract(ctx, env.Cont, c.at); ok != c.ok || got != c.want {
				t.Fatalf("MappedContract(%d) = %v, %v", c.at, got, ok)
			}
		}
		if got, ok := On(q).MappedContract(ctx, a, 0); !ok || got != a {
			t.Fatal("an ordinary instrument maps to itself")
		}

		// new data: a new contract C leads from day 12, B keeps its lead until then; only the new point is written
		c := env.Contract(3, "rb2407", "2024-07-15")
		env.Put(a, 10, ormtest.RollConst(5, 100, 100, 100)...)
		env.Put(b, 10, ormtest.RollConst(5, 110, 300, 300)...)
		env.Put(c, 8, ormtest.RollConst(2, 120, 5, 5)...)
		env.Put(c, 10, [3]float64{120, 10, 10}, [3]float64{121, 20, 20}, [3]float64{121, 400, 400}, [3]float64{122, 400, 400}, [3]float64{123, 400, 400})
		if res, err = On(q).SyncRollTable(ctx, env.Cont, orm.RollRule{}); err != nil {
			t.Fatal(err)
		}
		third := orm.AdjPoint{StartMS: ormtest.RollOpen(t, env.Days[13]), Factor: 100.0 / 110 * 110 / 121, SubID: 3}
		if !ormtest.SamePoints(res.Added, []orm.AdjPoint{third}) || len(res.Conflicts) != 0 || res.Switches[0].DecisionMS != env.Days[12] {
			t.Fatalf("incremental sync = %+v", res)
		}
		want = append(want, third)
		if got := env.Stored(t); !ormtest.SamePoints(got, want) {
			t.Fatalf("stored = %+v", got)
		}
		if got, ok := On(q).MappedContract(ctx, env.Cont, ormtest.RollOpen(t, env.Days[14])); !ok || got != c {
			t.Fatalf("MappedContract after the third roll = %v", got)
		}
		if res, err = On(q).SyncRollTable(ctx, env.Cont, orm.RollRule{}); err != nil || len(res.Added) != 0 {
			t.Fatalf("repeat = %+v err=%v", res, err)
		}

		// a stored point that disagrees is kept and reported; points after it continue the stored factors
		if _, err := adjust.On(q).AddAdjFactors(ctx, []adjust.AddAdjFactorsParams{{Sid: 100, SubID: 3, StartMs: third.StartMS, Factor: 0.5, Share: 1}}); err != nil {
			t.Fatal(err)
		}
		if res, err = On(q).SyncRollTable(ctx, env.Cont, orm.RollRule{}); err != nil || len(res.Added) != 0 || len(res.Conflicts) == 0 {
			t.Fatalf("conflicting table = %+v err=%v", res, err)
		}
		hit := false
		for _, cf := range res.Conflicts {
			if cf.StartMS == third.StartMS && cf.Stored.Factor == 0.5 && ormtest.AdjNear(cf.Got.Factor, third.Factor) && cf.Got.SubID == 3 {
				hit = true
			}
		}
		if !hit {
			t.Fatalf("conflicts = %+v", res.Conflicts)
		}
		if got := env.Stored(t); got[2].Factor != 0.5 {
			t.Fatalf("a conflict rewrote the stored point: %+v", got)
		}
		// D takes over from C on day 16: the new factor is rebased on the stored 0.5
		d := env.Contract(4, "rb2409", "2024-09-13")
		env.Put(a, 15, ormtest.RollConst(5, 100, 100, 100)...)
		env.Put(b, 15, ormtest.RollConst(5, 110, 300, 300)...)
		env.Put(c, 15, ormtest.RollConst(5, 125, 400, 400)...)
		env.Put(d, 15, [3]float64{130, 900, 900}, [3]float64{131, 900, 900}, [3]float64{132, 900, 900}, [3]float64{133, 900, 900}, [3]float64{134, 900, 900})
		env.Put(c, 13, ormtest.RollConst(2, 121, 400, 400)...)
		if res, err = On(q).SyncRollTable(ctx, env.Cont, orm.RollRule{}); err != nil {
			t.Fatal(err)
		}
		if len(res.Added) != 1 || res.Added[0].SubID != 4 || !ormtest.AdjNear(res.Added[0].Factor, 0.5*125/130) {
			t.Fatalf("rebased sync = %+v", res)
		}
	})
}

func TestSyncRollTableFromVenue(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := newRollFakeEnv(t, quest)
		ctx, q := context.Background(), env.Q
		a, b := env.Contract(1, "rb2403", "2024-03-29"), env.Contract(2, "rb2405", "2024-05-15")
		venue := &ormtest.RollFakeVenue{Main: &banexg.Market{Symbol: "rb2403"}}
		// no bars and no table: nothing to anchor a point on
		if res, err := On(q).SyncRollTableFromVenue(ctx, env.Cont, venue, nil); err != nil || len(res.Added) != 0 {
			t.Fatalf("empty = %+v err=%v", res, err)
		}
		env.Put(a, 0, ormtest.RollConst(8, 100, 100, 100)...)
		env.Put(b, 0, ormtest.RollConst(8, 110, 10, 10)...)
		// the table is derived locally first (A), then the venue still names A
		res, err := On(q).SyncRollTableFromVenue(ctx, env.Cont, venue, nil)
		if err != nil || len(res.Added) != 1 || res.Added[0].SubID != 1 || venue.Calls != 1 {
			t.Fatalf("first = %+v err=%v calls=%d", res, err, venue.Calls)
		}
		// the venue moves to B: one point after the newest bar day (days[7] -> days[8] open), factor from the closes of day 7
		venue.Main = &banexg.Market{Symbol: "rb2405"}
		if res, err = On(q).SyncRollTableFromVenue(ctx, env.Cont, venue, nil); err != nil {
			t.Fatal(err)
		}
		want := orm.AdjPoint{StartMS: ormtest.RollOpen(t, env.Days[8]), Factor: 100.0 / 110, SubID: 2}
		if len(res.Added) != 1 || !ormtest.SamePoints(res.Added, []orm.AdjPoint{want}) || res.Switches[0].Reason != RollReasonVenue {
			t.Fatalf("venue roll = %+v", res)
		}
		if res, err = On(q).SyncRollTableFromVenue(ctx, env.Cont, venue, nil); err != nil || len(res.Added) != 0 {
			t.Fatalf("repeat = %+v err=%v", res, err)
		}
		if got := env.Stored(t); !ormtest.SamePoints(got, []orm.AdjPoint{{StartMS: ormtest.RollOpen(t, env.Days[0]), Factor: 1, SubID: 1}, want}) {
			t.Fatalf("stored = %+v", got)
		}
		// a contract without a common trading day gets step 1 and says so
		c := env.Contract(3, "rb2407", "2024-07-15")
		env.Put(c, 10, ormtest.RollConst(2, 140, 5, 5)...)
		env.Put(b, 8, ormtest.RollConst(2, 111, 10, 10)...)
		venue.Main = &banexg.Market{Symbol: "rb2407"}
		if res, err = On(q).SyncRollTableFromVenue(ctx, env.Cont, venue, nil); err != nil || len(res.Added) != 1 ||
			res.Switches[0].Reason != RollReasonVenueNoClose || !ormtest.AdjNear(res.Added[0].Factor, want.Factor) || res.Added[0].StartMS != ormtest.RollOpen(t, env.Days[12]) {
			t.Fatalf("no common day = %+v err=%v", res, err)
		}
		// an unknown main contract and a venue error write nothing
		venue.Main = &banexg.Market{Symbol: "rb9999"}
		if _, err = On(q).SyncRollTableFromVenue(ctx, env.Cont, venue, nil); err == nil {
			t.Fatal("a main contract outside the catalog must be an error")
		}
		venue.Main, venue.Err = nil, errs.NewMsg(errs.CodeNotSupport, "no")
		if _, err = On(q).SyncRollTableFromVenue(ctx, env.Cont, venue, nil); err == nil {
			t.Fatal("the venue error must be returned")
		}
		if len(env.Stored(t)) != 3 {
			t.Fatalf("stored = %+v", env.Stored(t))
		}
	})
}

func TestSyncRollsAfterDownloadHook(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := newRollFakeEnv(t, quest)
		ctx, q := context.Background(), env.Q
		a, b := env.Contract(1, "rb2403", "2024-03-29"), env.Contract(2, "rb2405", "2024-05-15")
		env.Put(a, 0, ormtest.RollConst(6, 100, 100, 100)...)
		env.Put(b, 0, ormtest.RollConst(6, 110, 10, 10)...)

		// a live run never syncs here: data/live_roll_sync.go is the only writer (all contracts' bars in)
		opts := q.KlineRuntimeOptions()
		opts.Live = true
		syncRollsAfterDownload(ctx, q.WithKlineRuntimeOptions(opts), a, 1000)
		if got := env.Stored(t); len(got) != 0 {
			t.Fatalf("the live run wrote a roll table from the download hook: %+v", got)
		}
		opts.Live = false
		q = q.WithKlineRuntimeOptions(opts)
		// a download of a contract extends the table of its continuous instrument
		syncRollsAfterDownload(ctx, q, a, 1000)
		if got := env.Stored(t); len(got) != 1 || got[0].SubID != 1 {
			t.Fatalf("stored after the hook = %+v", got)
		}
		// throttled like the adjustment sync
		env.Put(b, 6, ormtest.RollConst(4, 110, 500, 500)...)
		env.Put(a, 6, ormtest.RollConst(4, 100, 100, 100)...)
		syncRollsAfterDownload(ctx, q, b, 2000)
		if got := env.Stored(t); len(got) != 1 {
			t.Fatalf("a throttled hook wrote: %+v", got)
		}
		// after the interval, with the rule of the catalog (calendar: the nearest expiry never changes here)
		env.Catalog.SetRollRules(func(ins *orm.Instrument) orm.RollRule {
			if ins.ID != 100 {
				t.Fatalf("rule asked for %d", ins.ID)
			}
			return orm.RollRule{LeadDays: 2}
		})
		syncRollsAfterDownload(ctx, q, env.Cont, 1000+adjSyncEveryMS+1)
		if got := env.Stored(t); len(got) != 2 || got[1].SubID != 2 || got[1].StartMS != ormtest.RollOpen(t, env.Days[8]) {
			t.Fatalf("stored after the second hook = %+v", got)
		}
		// a Combined instrument whose line is a corporate-action line is left alone
		other := catalogtest.TestBindCalendar(env.Catalog, &orm.Instrument{ID: 101, Scope: "XR", Asset: banexg.AssetFuture, Kind: orm.KindFuture,
			Symbol: "rb-adj", Product: "rb", Combined: true}, "XR-cal", env.Cal)
		if _, err := adjust.On(q).AddAdjFactors(ctx, []adjust.AddAdjFactorsParams{{Sid: 101, StartMs: 5, Factor: 2, Share: 2}}); err != nil {
			t.Fatal(err)
		}
		syncRollsAfterDownload(ctx, q, other, 10*adjSyncEveryMS)
		if got := adjusttest.StoredPoints(t, q, 101); len(got) != 1 {
			t.Fatalf("an adjustment line was changed: %+v", got)
		}
		// an instrument that is not a future does nothing
		syncRollsAfterDownload(ctx, q, env.Instrument(t, 7, "stock"), 20*adjSyncEveryMS)
	})
}

// The stored factor of a roll steps by old close / new close, so the event's PriceRatio (what a level of the old
// contract is multiplied by) is new close / old close: a stop 5% below A's close of 100 stays 5% below B's close
// of 110 (95 * 1.1 = 104.5).
func TestRollEventPriceRatioIsNewCloseOverOldClose(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := newRollFakeEnv(t, quest)
		ctx, q := context.Background(), env.Q
		a, b := env.Contract(1, "rb2403", "2024-03-29"), env.Contract(2, "rb2405", "2024-05-15")
		env.Put(a, 0, ormtest.RollConst(10, 100, 100, 100)...)
		env.Put(b, 0, append(ormtest.RollConst(5, 110, 10, 10), ormtest.RollConst(5, 110, 300, 300)...)...)
		if _, err := On(q).SyncRollTable(ctx, env.Cont, orm.RollRule{}); err != nil {
			t.Fatal(err)
		}
		line, err := adjust.On(q).GetFactorLine(ctx, env.Cont.ID)
		if err != nil {
			t.Fatal(err)
		}
		rollMS := ormtest.RollOpen(t, env.Days[6])
		evt := line.EventAt(env.Cont, rollMS)
		if evt == nil || evt.Kind != orm.AdjEventRoll || !ormtest.AdjNear(evt.Factor, 100.0/110) || !ormtest.AdjNear(evt.PriceRatio, 110.0/100) {
			t.Fatalf("roll event = %+v", evt)
		}
		stop := 95.0 // 5% below A's close of 100
		if got := stop * evt.PriceRatio; !ormtest.AdjNear(got, 104.5) || !ormtest.AdjNear(got/110, stop/100) {
			t.Fatalf("a level of 95 on A is %v on B, want 104.5 (5%% below 110)", got)
		}
	})
}

// The download hook never follows the venue's main contract: it seeds an empty table with the lead rule and
// leaves a table that already has points to the live sync.
func TestSyncRollsAfterDownloadHookVenueRuleSeedsEmptyTableOnly(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := newRollFakeEnv(t, quest)
		ctx := context.Background()
		opts := env.Q.KlineRuntimeOptions()
		opts.Live = false
		q := env.Q.WithKlineRuntimeOptions(opts)
		a, b := env.Contract(1, "rb2403", "2024-03-29"), env.Contract(2, "rb2405", "2024-05-15")
		env.Put(a, 0, ormtest.RollConst(6, 100, 100, 100)...)
		env.Put(b, 0, ormtest.RollConst(6, 110, 10, 10)...)
		env.Catalog.SetRollRules(func(*orm.Instrument) orm.RollRule { return orm.RollRule{Kind: orm.RollKindVenue} })
		syncRollsAfterDownload(ctx, q, a, 1000)
		if got := env.Stored(t); len(got) != 1 || got[0].SubID != 1 {
			t.Fatalf("the empty table was not seeded: %+v", got)
		}
		env.Put(a, 6, ormtest.RollConst(4, 100, 100, 100)...)
		env.Put(b, 6, ormtest.RollConst(4, 110, 500, 500)...)
		syncRollsAfterDownload(ctx, q, b, 1000+adjSyncEveryMS+1)
		if got := env.Stored(t); len(got) != 1 {
			t.Fatalf("the hook extended a venue-rule table: %+v", got)
		}
	})
}

// RollInputGaps names the contracts that traded by the day but have no daily bar of it stored: what the live
// driver must wait for (or download) before it syncs the table of the day.
func TestRollInputGapsListsContractsWithoutTheDaysBar(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := newRollFakeEnv(t, quest)
		a, b := env.Contract(1, "rb2403", "2024-03-29"), env.Contract(2, "rb2405", "2024-05-15")
		storage.Attached[rollHooks](env.Storage).HasBar = func(_ context.Context, _ *storage.Queries, ins *orm.Instrument, dayMS int64) (bool, *errs.Error) {
			for _, bar := range env.Bars[ins.ID] {
				if bar.DayMS == dayMS {
					return true, nil
				}
			}
			return false, nil
		}
		env.Put(a, 0, ormtest.RollConst(10, 100, 100, 100)...)
		env.Put(b, 0, ormtest.RollConst(9, 110, 10, 10)...) // B lacks the 10th day
		day := env.Days[9]
		gaps, err := On(env.Q).RollInputGaps(context.Background(), env.Cont, day)
		if err != nil || len(gaps) != 1 || gaps[0] != b {
			t.Fatalf("gaps = %v, err = %v", gaps, err)
		}
		// a contract that expired before the day is not waited for
		a.Expiry = day - 1
		b.Expiry = 0
		env.Put(b, 9, ormtest.RollConst(1, 110, 10, 10)...)
		if gaps, err = On(env.Q).RollInputGaps(context.Background(), env.Cont, day); err != nil || len(gaps) != 0 {
			t.Fatalf("gaps after the contracts caught up: %v, err = %v", gaps, err)
		}
	})
}
