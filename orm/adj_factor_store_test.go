package orm

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/banbox/banbot/core"
)

func getFactors(t *testing.T, q *Queries, sid int32) []AdjFactor {
	t.Helper()
	rows, err := q.GetAdjFactors(context.Background(), sid)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]AdjFactor, 0, len(rows))
	for _, row := range rows {
		out = append(out, *row)
	}
	return out
}

func factorLine(t *testing.T, q *Queries, sid int32) *FactorLine {
	t.Helper()
	line, err := q.GetFactorLine(context.Background(), sid)
	if err != nil {
		t.Fatal(err)
	}
	return line
}

func TestAdjFactorsRoundTripShareSubIDAndPurge(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjTestEnv(t, quest, 5)
		ctx, q := context.Background(), env.q
		// 100 is a continuous series trading contract 11 and then 12; 7 is a stock.
		n, err := q.AddAdjFactors(ctx, []AddAdjFactorsParams{
			{Sid: 100, SubID: 11, StartMs: 1 * adjTestDay, Factor: 1},
			{Sid: 100, SubID: 12, StartMs: 40 * adjTestDay, Factor: 0.98},
			{Sid: 7, StartMs: 10 * adjTestDay, Factor: 2.1, Share: 2},
			{Sid: 7, StartMs: 20 * adjTestDay, Factor: 2.2},
		})
		if err != nil || n != 4 {
			t.Fatalf("add wrote %d rows, err=%v", n, err)
		}
		want := []AdjFactor{
			{Sid: 7, StartMs: 10 * adjTestDay, Factor: 2.1, Share: 2},
			{Sid: 7, StartMs: 20 * adjTestDay, Factor: 2.2, Share: 1}, // share 0 is stored as 1
		}
		if got := getFactors(t, q, 7); !reflect.DeepEqual(got, want) {
			t.Fatalf("stock factors = %+v", got)
		}
		roll := getFactors(t, q, 100)
		if len(roll) != 2 || roll[0].SubID != 11 || roll[1].SubID != 12 || roll[1].Factor != 0.98 || roll[1].Share != 1 {
			t.Fatalf("roll table = %+v", roll)
		}
		// upsert by key
		if _, err := q.AddAdjFactors(ctx, []AddAdjFactorsParams{{Sid: 100, SubID: 12, StartMs: 40 * adjTestDay, Factor: 0.97}}); err != nil {
			t.Fatal(err)
		}
		if roll = getFactors(t, q, 100); len(roll) != 2 || roll[1].Factor != 0.97 {
			t.Fatalf("roll table after upsert = %+v", roll)
		}
		if _, err := q.AddAdjFactors(ctx, []AddAdjFactorsParams{{Sid: 7, StartMs: 1, Factor: 0}}); err == nil {
			t.Fatal("a factor of 0 was stored")
		}

		// a ranged purge of the stock
		if err := q.DelFactors(7, 15*adjTestDay, 0); err != nil {
			t.Fatal(err)
		}
		if got := getFactors(t, q, 7); len(got) != 1 || got[0].StartMs != 10*adjTestDay {
			t.Fatalf("after ranged purge = %+v", got)
		}
		// purging a contract removes its points from the series that trades it
		if err := q.DelAdjFactors(ctx, 12); err != nil {
			t.Fatal(err)
		}
		if roll = getFactors(t, q, 100); len(roll) != 1 || roll[0].SubID != 11 {
			t.Fatalf("roll table after purging contract 12 = %+v", roll)
		}
		if err := q.DelAdjFactors(ctx, 7); err != nil {
			t.Fatal(err)
		}
		if got := getFactors(t, q, 7); len(got) != 0 {
			t.Fatalf("after purge = %+v", got)
		}
	})
}

func TestAppendAdjFactorsNeverRewritesHistory(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjTestEnv(t, quest, 5)
		ctx, q, db := context.Background(), env.q, env.db
		table := adjFactorTablePg
		if quest {
			table = adjFactorTableQ
		}
		res, err := q.AppendAdjFactors(ctx, 7, []AdjPoint{
			{StartMS: 20 * adjTestDay, Factor: 2.2, Share: 2},
			{StartMS: 10 * adjTestDay, Factor: 1.1},
			{StartMS: 15 * adjTestDay, Factor: 1.1, Share: 1}, // changes nothing: not stored
		})
		if err != nil || len(res.Added) != 2 || len(res.Conflicts) != 0 {
			t.Fatalf("first append: %+v err=%v", res, err)
		}
		want := []AdjFactor{
			{Sid: 7, StartMs: 10 * adjTestDay, Factor: 1.1, Share: 1},
			{Sid: 7, StartMs: 20 * adjTestDay, Factor: 2.2, Share: 2},
		}
		if got := getFactors(t, q, 7); !reflect.DeepEqual(got, want) {
			t.Fatalf("stored = %+v", got)
		}
		writes := db.execs(table)

		// A later answer: the same history (silently accepted), a restated old point, a point the stored line
		// does not have, a different value at the newest point, and one new point.
		res, err = q.AppendAdjFactors(ctx, 7, []AdjPoint{
			{StartMS: 10 * adjTestDay, Factor: 1.1 * (1 + 1e-9)},
			{StartMS: 12 * adjTestDay, Factor: 1.3},
			{StartMS: 20 * adjTestDay, Factor: 2.5, Share: 2},
			{StartMS: 30 * adjTestDay, Factor: 3.3, Share: 2},
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Added) != 1 || res.Added[0].StartMS != 30*adjTestDay {
			t.Fatalf("added = %+v, want only the point after the newest stored one", res.Added)
		}
		if len(res.Conflicts) != 2 || res.Conflicts[0].StartMS != 12*adjTestDay || res.Conflicts[1].StartMS != 20*adjTestDay {
			t.Fatalf("conflicts = %+v", res.Conflicts)
		}
		if c := res.Conflicts[0]; c.Stored.Factor != 1.1 || c.Got.Factor != 1.3 {
			t.Fatalf("conflict does not report both values: %+v", c)
		}
		want = append(want, AdjFactor{Sid: 7, StartMs: 30 * adjTestDay, Factor: 3.3, Share: 2})
		if got := getFactors(t, q, 7); !reflect.DeepEqual(got, want) {
			t.Fatalf("history was rewritten: %+v", got)
		}
		if db.execs(table) != writes+1 {
			t.Fatalf("the second append wrote %d statements, want 1", db.execs(table)-writes)
		}
		// nothing new: nothing written
		if res, err = q.AppendAdjFactors(ctx, 7, []AdjPoint{{StartMS: 30 * adjTestDay, Factor: 3.3, Share: 2}}); err != nil ||
			len(res.Added) != 0 || len(res.Conflicts) != 0 || db.execs(table) != writes+1 {
			t.Fatalf("idempotent append: %+v err=%v", res, err)
		}

		// roll tables are not append-only lines
		if _, err := q.AppendAdjFactors(ctx, 7, []AdjPoint{{StartMS: 40 * adjTestDay, Factor: 1, SubID: 3}}); err == nil || err.Code != core.ErrBadConfig {
			t.Fatalf("a contract point was appended: %v", err)
		}
		if _, err := q.AddAdjFactors(ctx, []AddAdjFactorsParams{{Sid: 100, SubID: 11, StartMs: adjTestDay, Factor: 1}}); err != nil {
			t.Fatal(err)
		}
		if _, err := q.AppendAdjFactors(ctx, 100, []AdjPoint{{StartMS: 40 * adjTestDay, Factor: 2}}); err == nil {
			t.Fatal("appended to a roll table")
		}
		if _, err := q.AppendAdjFactors(ctx, 7, []AdjPoint{{StartMS: 50 * adjTestDay, Factor: math.Inf(1)}}); err == nil {
			t.Fatal("an infinite factor was appended")
		}
	})
}

func TestAdjFactorWritesQuestVisibilityTimeoutKeepsRows(t *testing.T) {
	env := newAdjTestEnv(t, true, 3)
	ctx, db, q := context.Background(), env.db, env.q
	// polling path: visible at the third probe
	db.applyAfter = 2
	if _, err := q.AppendAdjFactors(ctx, 7, []AdjPoint{{StartMS: 10 * adjTestDay, Factor: 1.1}}); err != nil {
		t.Fatal(err)
	}
	if db.factorProbes != 3 {
		t.Fatalf("visibility polls = %d, want 3", db.factorProbes)
	}
	if line := factorLine(t, q, 7); line == nil || len(line.Points) != 1 {
		t.Fatalf("line after the visible append = %+v", line)
	}

	// timeout path
	db.applyAfter, db.factorProbes = -1, 0
	res, err := q.AppendAdjFactors(ctx, 7, []AdjPoint{{StartMS: 20 * adjTestDay, Factor: 2.2, Share: 2}})
	requireAdjErr(t, err, core.ErrDbReadFail, "table=adj_factors_q sid=7")
	if res == nil || len(res.Added) != 1 || db.factorProbes != 3 {
		t.Fatalf("timeout must report the written points: res=%+v polls=%d", res, db.factorProbes)
	}
	if len(db.pendingFactors) != 1 || db.pendingFactors[0].deleted || db.execs(adjFactorTableQ) != 2 {
		t.Fatalf("a timeout must keep the written version and write nothing else: pending=%+v log=%v", db.pendingFactors, db.log)
	}
	// Readers still see the old line and must not cache it as the final answer.
	if line := factorLine(t, q, 7); len(line.Points) != 1 {
		t.Fatalf("line while the version is invisible = %+v", line.Points)
	}
	// An appender must not plan from a WAL that is behind: it would append the same date again or accept an
	// older one.
	db.walLag[adjFactorTableQ] = -1
	_, err = q.AppendAdjFactors(ctx, 7, []AdjPoint{{StartMS: 15 * adjTestDay, Factor: 1.5}})
	requireAdjErr(t, err, core.ErrDbReadFail, "WAL not applied before timeout: table=adj_factors_q sid=7")
	if db.execs(adjFactorTableQ) != 2 {
		t.Fatalf("an appender planned from an unapplied WAL: %v", db.log)
	}

	// The WAL applies later: the retry writes nothing and the next read has the point.
	db.walLag[adjFactorTableQ] = 0
	db.apply()
	res, err = q.AppendAdjFactors(ctx, 7, []AdjPoint{{StartMS: 20 * adjTestDay, Factor: 2.2, Share: 2}})
	if err != nil || len(res.Added) != 0 || len(res.Conflicts) != 0 || db.execs(adjFactorTableQ) != 2 {
		t.Fatalf("retry: res=%+v err=%v log=%v", res, err, db.log)
	}
	if line := factorLine(t, q, 7); len(line.Points) != 2 || line.Points[1].Share != 2 {
		t.Fatalf("line after the retry = %+v", line.Points)
	}

	// AddAdjFactors (roll tables) and removals wait the same way and keep their rows.
	db.applyAfter, db.factorProbes = -1, 0
	if _, err := q.AddAdjFactors(ctx, []AddAdjFactorsParams{{Sid: 100, SubID: 11, StartMs: adjTestDay, Factor: 1}}); err == nil {
		t.Fatal("AddAdjFactors returned before its version was visible")
	}
	if len(db.pendingFactors) != 1 {
		t.Fatalf("AddAdjFactors timeout dropped its row: %+v", db.pendingFactors)
	}
	db.apply()
	if err := q.DelAdjFactors(ctx, 7); err == nil {
		t.Fatal("DelAdjFactors returned before its tombstones were visible")
	}
	if len(db.pendingFactors) != 2 || !db.pendingFactors[0].deleted {
		t.Fatalf("removal timeout must keep its tombstones: %+v", db.pendingFactors)
	}
	// an insert failure is an execution error, and nothing is reported as added
	db.apply()
	db.failExec = errors.New("disk full")
	res, err = q.AppendAdjFactors(ctx, 9, []AdjPoint{{StartMS: adjTestDay, Factor: 2}})
	if err == nil || err.Code != core.ErrDbExecFail || res != nil {
		t.Fatalf("insert failure: res=%+v err=%v", res, err)
	}
}

func TestGetFactorLineCachesPerCatalogAndFindsForeignWrites(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjTestEnv(t, quest, 5)
		ctx, db := context.Background(), env.db
		env.instrument(t, 11, "AU2406")
		env.instrument(t, 12, "AU2408")
		q := env.q
		if _, err := q.AddAdjFactors(ctx, []AddAdjFactorsParams{
			{Sid: 100, SubID: 11, StartMs: 1 * adjTestDay, Factor: 1},
			{Sid: 100, SubID: 12, StartMs: 40 * adjTestDay, Factor: 0.98},
		}); err != nil {
			t.Fatal(err)
		}
		line := factorLine(t, q, 100)
		if line == nil || line.Sid != 100 || len(line.Points) != 2 || !line.Continuous() {
			t.Fatalf("roll line = %+v", line)
		}
		if line.Points[0].Ins != env.catalog.BySID(11) || line.Points[1].Ins != env.catalog.BySID(12) || line.Points[1].SubID != 12 {
			t.Fatalf("contracts were not resolved through the catalog: %+v", line.Points)
		}
		if got := line.Points[1]; got.StartMS != 40*adjTestDay || got.Factor != 0.98 || got.Share != 1 {
			t.Fatalf("point = %+v", got)
		}

		// Cached: no further database read for a known line, and none at all for instruments without points.
		stamps, sets, lines := db.stampReads, db.sidSetReads, db.lineReads
		for i := 0; i < 3; i++ {
			if again := factorLine(t, q, 100); again != line {
				t.Fatal("a cached line was rebuilt")
			}
			if none := factorLine(t, q, 7); none != nil || !none.Empty() {
				t.Fatalf("instrument without factors has a line: %+v", none)
			}
		}
		if db.stampReads != stamps || db.sidSetReads != sets || db.lineReads != lines {
			t.Fatalf("cached reads touched the database: stamps %d->%d sets %d->%d lines %d->%d",
				stamps, db.stampReads, sets, db.sidSetReads, lines, db.lineReads)
		}

		// A write through the same catalog is visible at once, also for an instrument that had no line.
		if _, err := q.AppendAdjFactors(ctx, 7, []AdjPoint{{StartMS: 10 * adjTestDay, Factor: 2, Share: 2}}); err != nil {
			t.Fatal(err)
		}
		if got := factorLine(t, q, 7); got == nil || len(got.Points) != 1 || got.Points[0].Ins != nil || got.Continuous() {
			t.Fatalf("line after own write = %+v", got)
		}
		if again := factorLine(t, q, 100); again != line {
			t.Fatal("a write to another instrument dropped an unrelated cached line")
		}

		// Another runtime on the same database has its own cache. As a live process it serves its cached answer
		// until FactorLineTTL of its clock has passed, then finds what the first runtime wrote.
		other := newAdjTestEnvOn(t, db)
		live := other.at(adjTestNow, false)
		if got := factorLine(t, live, 7); len(got.Points) != 1 {
			t.Fatalf("other runtime, first read = %+v", got)
		}
		if _, err := q.AppendAdjFactors(ctx, 7, []AdjPoint{{StartMS: 20 * adjTestDay, Factor: 3, Share: 2}}); err != nil {
			t.Fatal(err)
		}
		if got := factorLine(t, q, 7); len(got.Points) != 2 {
			t.Fatalf("writer's own view = %+v", got.Points)
		}
		soon := other.at(adjTestNow+other.storage.factorLineTTL().Milliseconds()-1, false)
		if got := factorLine(t, soon, 7); len(got.Points) != 1 {
			t.Fatalf("other runtime inside the TTL = %+v, want its cached line", got.Points)
		}
		later := other.at(adjTestNow+other.storage.factorLineTTL().Milliseconds(), false)
		if got := factorLine(t, later, 7); len(got.Points) != 2 || got.Points[1].Factor != 3 {
			t.Fatalf("other runtime after the TTL = %+v, want the foreign write", got.Points)
		}
		// Nothing changed since: the next probe keeps the cache.
		lines = db.lineReads
		muchLater := other.at(adjTestNow+5*other.storage.factorLineTTL().Milliseconds(), false)
		if got := factorLine(t, muchLater, 7); len(got.Points) != 2 || db.lineReads != lines {
			t.Fatalf("an unchanged table dropped the cache: line reads %d->%d", lines, db.lineReads)
		}

		// A backtest runtime has a simulated clock: it loads once and is only refreshed by its own writes.
		bt := newAdjTestEnvOn(t, db)
		if got := factorLine(t, bt.at(adjTestNow, true), 7); len(got.Points) != 2 {
			t.Fatalf("backtest runtime, first read = %+v", got)
		}
		stamps = db.stampReads
		if got := factorLine(t, bt.at(adjTestNow+100*adjTestDay, true), 7); len(got.Points) != 2 || db.stampReads != stamps {
			t.Fatalf("a backtest probed the table again: stamps %d->%d", stamps, db.stampReads)
		}

		// A removal through a catalog clears its cache, also for lines that name the removed contract.
		if err := q.DelAdjFactors(ctx, 12); err != nil {
			t.Fatal(err)
		}
		if got := factorLine(t, q, 100); len(got.Points) != 1 || got.Points[0].SubID != 11 {
			t.Fatalf("roll line after purging contract 12 = %+v", got.Points)
		}
	})
}

func TestGetFactorLineWithoutCatalogReadsTheDatabase(t *testing.T) {
	env := newAdjTestEnv(t, false, 3)
	if _, err := env.q.AppendAdjFactors(context.Background(), 7, []AdjPoint{{StartMS: adjTestDay, Factor: 2}}); err != nil {
		t.Fatal(err)
	}
	bare := env.storage.NewQueries(env.db).WithKlineRuntimeOptions(testKlineOptions(env.storage)) // no catalog
	for i := 1; i <= 2; i++ {
		reads := env.db.lineReads
		if line := factorLine(t, bare, 7); len(line.Points) != 1 || env.db.lineReads != reads+1 {
			t.Fatalf("read %d: line=%+v reads %d->%d", i, line, reads, env.db.lineReads)
		}
	}
	if line := factorLine(t, bare, 8); line != nil {
		t.Fatalf("no rows must give a nil line: %+v", line)
	}
}

func TestCumulativeRollFactors(t *testing.T) {
	// Old tables: f_i = close of the new contract / close of the old contract at the roll.
	adjacent := []float64{1, 1.02, 0.95}
	got := CumulativeRollFactors(1, adjacent)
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
	if next := CumulativeRollFactors(got[2], []float64{1.1}); math.Abs(next[0]-got[2]/1.1) > 1e-15 {
		t.Fatalf("continuation = %v", next)
	}
}
