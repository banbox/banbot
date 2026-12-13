package adjust_test

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/adjust/adjusttest"
	"github.com/banbox/banbot/orm/ormtest"
)

func TestAdjFactorsRoundTripShareSubIDAndPurge(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := adjusttest.NewAdjTestEnv(t, quest, 5)
		ctx, q := context.Background(), env.Q
		// 100 is a continuous series trading contract 11 and then 12; 7 is a stock.
		n, err := adjust.On(q).AddAdjFactors(ctx, []adjust.AddAdjFactorsParams{
			{Sid: 100, SubID: 11, StartMs: 1 * ormtest.AdjTestDay, Factor: 1},
			{Sid: 100, SubID: 12, StartMs: 40 * ormtest.AdjTestDay, Factor: 0.98},
			{Sid: 7, StartMs: 10 * ormtest.AdjTestDay, Factor: 2.1, Share: 2},
			{Sid: 7, StartMs: 20 * ormtest.AdjTestDay, Factor: 2.2},
		})
		if err != nil || n != 4 {
			t.Fatalf("add wrote %d rows, err=%v", n, err)
		}
		want := []orm.AdjFactor{
			{Sid: 7, StartMs: 10 * ormtest.AdjTestDay, Factor: 2.1, Share: 2},
			{Sid: 7, StartMs: 20 * ormtest.AdjTestDay, Factor: 2.2, Share: 1}, // share 0 is stored as 1
		}
		if got := adjusttest.GetFactors(t, q, 7); !reflect.DeepEqual(got, want) {
			t.Fatalf("stock factors = %+v", got)
		}
		roll := adjusttest.GetFactors(t, q, 100)
		if len(roll) != 2 || roll[0].SubID != 11 || roll[1].SubID != 12 || roll[1].Factor != 0.98 || roll[1].Share != 1 {
			t.Fatalf("roll table = %+v", roll)
		}
		// upsert by key
		if _, err := adjust.On(q).AddAdjFactors(ctx, []adjust.AddAdjFactorsParams{{Sid: 100, SubID: 12, StartMs: 40 * ormtest.AdjTestDay, Factor: 0.97}}); err != nil {
			t.Fatal(err)
		}
		if roll = adjusttest.GetFactors(t, q, 100); len(roll) != 2 || roll[1].Factor != 0.97 {
			t.Fatalf("roll table after upsert = %+v", roll)
		}
		if _, err := adjust.On(q).AddAdjFactors(ctx, []adjust.AddAdjFactorsParams{{Sid: 7, StartMs: 1, Factor: 0}}); err == nil {
			t.Fatal("a factor of 0 was stored")
		}

		// a ranged purge of the stock
		if err := adjust.On(q).DelFactors(context.Background(), 7, 15*ormtest.AdjTestDay, 0); err != nil {
			t.Fatal(err)
		}
		if got := adjusttest.GetFactors(t, q, 7); len(got) != 1 || got[0].StartMs != 10*ormtest.AdjTestDay {
			t.Fatalf("after ranged purge = %+v", got)
		}
		// purging a contract removes its points from the series that trades it
		if err := adjust.On(q).DelAdjFactors(ctx, 12); err != nil {
			t.Fatal(err)
		}
		if roll = adjusttest.GetFactors(t, q, 100); len(roll) != 1 || roll[0].SubID != 11 {
			t.Fatalf("roll table after purging contract 12 = %+v", roll)
		}
		if err := adjust.On(q).DelAdjFactors(ctx, 7); err != nil {
			t.Fatal(err)
		}
		if got := adjusttest.GetFactors(t, q, 7); len(got) != 0 {
			t.Fatalf("after purge = %+v", got)
		}
	})
}

func TestAppendAdjFactorsNeverRewritesHistory(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := adjusttest.NewAdjTestEnv(t, quest, 5)
		ctx, q, db := context.Background(), env.Q, env.Db
		table := adjust.AdjFactorTablePg
		if quest {
			table = adjust.AdjFactorTableQ
		}
		res, err := adjust.On(q).AppendAdjFactors(ctx, 7, []orm.AdjPoint{
			{StartMS: 20 * ormtest.AdjTestDay, Factor: 2.2, Share: 2},
			{StartMS: 10 * ormtest.AdjTestDay, Factor: 1.1},
			{StartMS: 15 * ormtest.AdjTestDay, Factor: 1.1, Share: 1}, // changes nothing: not stored
		})
		if err != nil || len(res.Added) != 2 || len(res.Conflicts) != 0 {
			t.Fatalf("first append: %+v err=%v", res, err)
		}
		want := []orm.AdjFactor{
			{Sid: 7, StartMs: 10 * ormtest.AdjTestDay, Factor: 1.1, Share: 1},
			{Sid: 7, StartMs: 20 * ormtest.AdjTestDay, Factor: 2.2, Share: 2},
		}
		if got := adjusttest.GetFactors(t, q, 7); !reflect.DeepEqual(got, want) {
			t.Fatalf("stored = %+v", got)
		}
		writes := db.Execs(table)

		// A later answer: the same history (silently accepted), a restated old point, a point the stored line
		// does not have, a different value at the newest point, and one new point.
		res, err = adjust.On(q).AppendAdjFactors(ctx, 7, []orm.AdjPoint{
			{StartMS: 10 * ormtest.AdjTestDay, Factor: 1.1 * (1 + 1e-9)},
			{StartMS: 12 * ormtest.AdjTestDay, Factor: 1.3},
			{StartMS: 20 * ormtest.AdjTestDay, Factor: 2.5, Share: 2},
			{StartMS: 30 * ormtest.AdjTestDay, Factor: 3.3, Share: 2},
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Added) != 1 || res.Added[0].StartMS != 30*ormtest.AdjTestDay {
			t.Fatalf("added = %+v, want only the point after the newest stored one", res.Added)
		}
		if len(res.Conflicts) != 2 || res.Conflicts[0].StartMS != 12*ormtest.AdjTestDay || res.Conflicts[1].StartMS != 20*ormtest.AdjTestDay {
			t.Fatalf("conflicts = %+v", res.Conflicts)
		}
		if c := res.Conflicts[0]; c.Stored.Factor != 1.1 || c.Got.Factor != 1.3 {
			t.Fatalf("conflict does not report both values: %+v", c)
		}
		want = append(want, orm.AdjFactor{Sid: 7, StartMs: 30 * ormtest.AdjTestDay, Factor: 3.3, Share: 2})
		if got := adjusttest.GetFactors(t, q, 7); !reflect.DeepEqual(got, want) {
			t.Fatalf("history was rewritten: %+v", got)
		}
		if db.Execs(table) != writes+1 {
			t.Fatalf("the second append wrote %d statements, want 1", db.Execs(table)-writes)
		}
		// nothing new: nothing written
		if res, err = adjust.On(q).AppendAdjFactors(ctx, 7, []orm.AdjPoint{{StartMS: 30 * ormtest.AdjTestDay, Factor: 3.3, Share: 2}}); err != nil ||
			len(res.Added) != 0 || len(res.Conflicts) != 0 || db.Execs(table) != writes+1 {
			t.Fatalf("idempotent append: %+v err=%v", res, err)
		}

		// roll tables are not append-only lines
		if _, err := adjust.On(q).AppendAdjFactors(ctx, 7, []orm.AdjPoint{{StartMS: 40 * ormtest.AdjTestDay, Factor: 1, SubID: 3}}); err == nil || err.Code != core.ErrBadConfig {
			t.Fatalf("a contract point was appended: %v", err)
		}
		if _, err := adjust.On(q).AddAdjFactors(ctx, []adjust.AddAdjFactorsParams{{Sid: 100, SubID: 11, StartMs: ormtest.AdjTestDay, Factor: 1}}); err != nil {
			t.Fatal(err)
		}
		if _, err := adjust.On(q).AppendAdjFactors(ctx, 100, []orm.AdjPoint{{StartMS: 40 * ormtest.AdjTestDay, Factor: 2}}); err == nil {
			t.Fatal("appended to a roll table")
		}
		if _, err := adjust.On(q).AppendAdjFactors(ctx, 7, []orm.AdjPoint{{StartMS: 50 * ormtest.AdjTestDay, Factor: math.Inf(1)}}); err == nil {
			t.Fatal("an infinite factor was appended")
		}
	})
}

func TestAdjFactorWritesQuestVisibilityTimeoutKeepsRows(t *testing.T) {
	env := adjusttest.NewAdjTestEnv(t, true, 3)
	ctx, db, q := context.Background(), env.Db, env.Q
	// polling path: visible at the third probe
	db.ApplyAfter = 2
	if _, err := adjust.On(q).AppendAdjFactors(ctx, 7, []orm.AdjPoint{{StartMS: 10 * ormtest.AdjTestDay, Factor: 1.1}}); err != nil {
		t.Fatal(err)
	}
	if db.FactorProbes != 3 {
		t.Fatalf("visibility polls = %d, want 3", db.FactorProbes)
	}
	if line := adjusttest.FactorLine(t, q, 7); line == nil || len(line.Points) != 1 {
		t.Fatalf("line after the visible append = %+v", line)
	}

	// timeout path
	db.ApplyAfter, db.FactorProbes = -1, 0
	res, err := adjust.On(q).AppendAdjFactors(ctx, 7, []orm.AdjPoint{{StartMS: 20 * ormtest.AdjTestDay, Factor: 2.2, Share: 2}})
	ormtest.RequireAdjErr(t, err, core.ErrDbReadFail, "table=adj_factors_q sid=7")
	if res == nil || len(res.Added) != 1 || db.FactorProbes != 3 {
		t.Fatalf("timeout must report the written points: res=%+v polls=%d", res, db.FactorProbes)
	}
	if len(db.PendingFactors) != 1 || db.PendingFactors[0].Deleted || db.Execs(adjust.AdjFactorTableQ) != 2 {
		t.Fatalf("a timeout must keep the written version and write nothing else: pending=%+v log=%v", db.PendingFactors, db.Log)
	}
	// Readers still see the old line and must not cache it as the final answer.
	if line := adjusttest.FactorLine(t, q, 7); len(line.Points) != 1 {
		t.Fatalf("line while the version is invisible = %+v", line.Points)
	}
	// An appender must not plan from a WAL that is behind: it would append the same date again or accept an
	// older one.
	db.WalLag[adjust.AdjFactorTableQ] = -1
	_, err = adjust.On(q).AppendAdjFactors(ctx, 7, []orm.AdjPoint{{StartMS: 15 * ormtest.AdjTestDay, Factor: 1.5}})
	ormtest.RequireAdjErr(t, err, core.ErrDbReadFail, "WAL not applied before timeout: table=adj_factors_q sid=7")
	if db.Execs(adjust.AdjFactorTableQ) != 2 {
		t.Fatalf("an appender planned from an unapplied WAL: %v", db.Log)
	}

	// The WAL applies later: the retry writes nothing and the next read has the point.
	db.WalLag[adjust.AdjFactorTableQ] = 0
	db.Apply()
	res, err = adjust.On(q).AppendAdjFactors(ctx, 7, []orm.AdjPoint{{StartMS: 20 * ormtest.AdjTestDay, Factor: 2.2, Share: 2}})
	if err != nil || len(res.Added) != 0 || len(res.Conflicts) != 0 || db.Execs(adjust.AdjFactorTableQ) != 2 {
		t.Fatalf("retry: res=%+v err=%v log=%v", res, err, db.Log)
	}
	if line := adjusttest.FactorLine(t, q, 7); len(line.Points) != 2 || line.Points[1].Share != 2 {
		t.Fatalf("line after the retry = %+v", line.Points)
	}

	// AddAdjFactors (roll tables) and removals wait the same way and keep their rows.
	db.ApplyAfter, db.FactorProbes = -1, 0
	if _, err := adjust.On(q).AddAdjFactors(ctx, []adjust.AddAdjFactorsParams{{Sid: 100, SubID: 11, StartMs: ormtest.AdjTestDay, Factor: 1}}); err == nil {
		t.Fatal("AddAdjFactors returned before its version was visible")
	}
	if len(db.PendingFactors) != 1 {
		t.Fatalf("AddAdjFactors timeout dropped its row: %+v", db.PendingFactors)
	}
	db.Apply()
	if err := adjust.On(q).DelAdjFactors(ctx, 7); err == nil {
		t.Fatal("DelAdjFactors returned before its tombstones were visible")
	}
	if len(db.PendingFactors) != 2 || !db.PendingFactors[0].Deleted {
		t.Fatalf("removal timeout must keep its tombstones: %+v", db.PendingFactors)
	}
	// an insert failure is an execution error, and nothing is reported as added
	db.Apply()
	db.FailExec = errors.New("disk full")
	res, err = adjust.On(q).AppendAdjFactors(ctx, 9, []orm.AdjPoint{{StartMS: ormtest.AdjTestDay, Factor: 2}})
	if err == nil || err.Code != core.ErrDbExecFail || res != nil {
		t.Fatalf("insert failure: res=%+v err=%v", res, err)
	}
}

func TestGetFactorLineCachesPerCatalogAndFindsForeignWrites(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := adjusttest.NewAdjTestEnv(t, quest, 5)
		ctx, db := context.Background(), env.Db
		env.Instrument(t, 11, "AU2406")
		env.Instrument(t, 12, "AU2408")
		q := env.Q
		if _, err := adjust.On(q).AddAdjFactors(ctx, []adjust.AddAdjFactorsParams{
			{Sid: 100, SubID: 11, StartMs: 1 * ormtest.AdjTestDay, Factor: 1},
			{Sid: 100, SubID: 12, StartMs: 40 * ormtest.AdjTestDay, Factor: 0.98},
		}); err != nil {
			t.Fatal(err)
		}
		line := adjusttest.FactorLine(t, q, 100)
		if line == nil || line.Sid != 100 || len(line.Points) != 2 || !line.Continuous() {
			t.Fatalf("roll line = %+v", line)
		}
		if line.Points[0].Ins != env.Catalog.BySID(11) || line.Points[1].Ins != env.Catalog.BySID(12) || line.Points[1].SubID != 12 {
			t.Fatalf("contracts were not resolved through the catalog: %+v", line.Points)
		}
		if got := line.Points[1]; got.StartMS != 40*ormtest.AdjTestDay || got.Factor != 0.98 || got.Share != 1 {
			t.Fatalf("point = %+v", got)
		}

		// Cached: no further database read for a known line, and none at all for instruments without points.
		stamps, sets, lines := db.StampReads, db.SidSetReads, db.LineReads
		for i := 0; i < 3; i++ {
			if again := adjusttest.FactorLine(t, q, 100); again != line {
				t.Fatal("a cached line was rebuilt")
			}
			if none := adjusttest.FactorLine(t, q, 7); none != nil || !none.Empty() {
				t.Fatalf("instrument without factors has a line: %+v", none)
			}
		}
		if db.StampReads != stamps || db.SidSetReads != sets || db.LineReads != lines {
			t.Fatalf("cached reads touched the database: stamps %d->%d sets %d->%d lines %d->%d",
				stamps, db.StampReads, sets, db.SidSetReads, lines, db.LineReads)
		}

		// A write through the same catalog is visible at once, also for an instrument that had no line.
		if _, err := adjust.On(q).AppendAdjFactors(ctx, 7, []orm.AdjPoint{{StartMS: 10 * ormtest.AdjTestDay, Factor: 2, Share: 2}}); err != nil {
			t.Fatal(err)
		}
		if got := adjusttest.FactorLine(t, q, 7); got == nil || len(got.Points) != 1 || got.Points[0].Ins != nil || got.Continuous() {
			t.Fatalf("line after own write = %+v", got)
		}
		if again := adjusttest.FactorLine(t, q, 100); again != line {
			t.Fatal("a write to another instrument dropped an unrelated cached line")
		}

		// Another runtime on the same database has its own cache. As a live process it serves its cached answer
		// until FactorLineTTL of its clock has passed, then finds what the first runtime wrote.
		other := adjusttest.NewAdjTestEnvOn(t, db)
		live := other.At(ormtest.AdjTestNow, false)
		if got := adjusttest.FactorLine(t, live, 7); len(got.Points) != 1 {
			t.Fatalf("other runtime, first read = %+v", got)
		}
		if _, err := adjust.On(q).AppendAdjFactors(ctx, 7, []orm.AdjPoint{{StartMS: 20 * ormtest.AdjTestDay, Factor: 3, Share: 2}}); err != nil {
			t.Fatal(err)
		}
		if got := adjusttest.FactorLine(t, q, 7); len(got.Points) != 2 {
			t.Fatalf("writer's own view = %+v", got.Points)
		}
		soon := other.At(ormtest.AdjTestNow+other.Storage.FactorLineTTL().Milliseconds()-1, false)
		if got := adjusttest.FactorLine(t, soon, 7); len(got.Points) != 1 {
			t.Fatalf("other runtime inside the TTL = %+v, want its cached line", got.Points)
		}
		later := other.At(ormtest.AdjTestNow+other.Storage.FactorLineTTL().Milliseconds(), false)
		if got := adjusttest.FactorLine(t, later, 7); len(got.Points) != 2 || got.Points[1].Factor != 3 {
			t.Fatalf("other runtime after the TTL = %+v, want the foreign write", got.Points)
		}
		// Nothing changed since: the next probe keeps the cache.
		lines = db.LineReads
		muchLater := other.At(ormtest.AdjTestNow+5*other.Storage.FactorLineTTL().Milliseconds(), false)
		if got := adjusttest.FactorLine(t, muchLater, 7); len(got.Points) != 2 || db.LineReads != lines {
			t.Fatalf("an unchanged table dropped the cache: line reads %d->%d", lines, db.LineReads)
		}

		// A backtest runtime has a simulated clock: it loads once and is only refreshed by its own writes.
		bt := adjusttest.NewAdjTestEnvOn(t, db)
		if got := adjusttest.FactorLine(t, bt.At(ormtest.AdjTestNow, true), 7); len(got.Points) != 2 {
			t.Fatalf("backtest runtime, first read = %+v", got)
		}
		stamps = db.StampReads
		if got := adjusttest.FactorLine(t, bt.At(ormtest.AdjTestNow+100*ormtest.AdjTestDay, true), 7); len(got.Points) != 2 || db.StampReads != stamps {
			t.Fatalf("a backtest probed the table again: stamps %d->%d", stamps, db.StampReads)
		}

		// A removal through a catalog clears its cache, also for lines that name the removed contract.
		if err := adjust.On(q).DelAdjFactors(ctx, 12); err != nil {
			t.Fatal(err)
		}
		if got := adjusttest.FactorLine(t, q, 100); len(got.Points) != 1 || got.Points[0].SubID != 11 {
			t.Fatalf("roll line after purging contract 12 = %+v", got.Points)
		}
	})
}

func TestCumulativeRollFactors(t *testing.T) {
	// Old tables: f_i = close of the new contract / close of the old contract at the roll.
	adjacent := []float64{1, 1.02, 0.95}
	got := adjust.CumulativeRollFactors(1, adjacent)
	want := []float64{1, 1 / 1.02, 1 / 1.02 / 0.95}
	for i := range want {
		if math.Abs(got[i]-want[i]) > 1e-15 {
			t.Fatalf("cumulative = %v, want %v", got, want)
		}
	}
	// The old forward adjustment multiplied the bars of segment i by the product of the later f; the new one
	// multiplies by F_i / F_last. They are the same number.
	for i := range adjacent {
		old := 1.0
		for _, f := range adjacent[i+1:] {
			old *= f
		}
		if now := got[i] / got[len(got)-1]; math.Abs(now-old) > 1e-12 {
			t.Fatalf("segment %d: forward ratio %v, the old tables gave %v", i, now, old)
		}
	}
	if next := adjust.CumulativeRollFactors(got[2], []float64{1.1}); math.Abs(next[0]-got[2]/1.1) > 1e-15 {
		t.Fatalf("continuation = %v", next)
	}
}
