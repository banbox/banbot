package adjust_test

import (
	"context"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/adjust/adjusttest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
)

func TestCorpActionsRoundTripIdempotentSaveAndTombstones(t *testing.T) {
	ormtest.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := adjusttest.NewAdjTestEnv(t, quest, 5)
		ctx, q, db := context.Background(), env.Q, env.Db
		table := storage.CorpActionTablePg
		if quest {
			table = storage.CorpActionTableQ
		}
		want := ormtest.AdjTestActions(7)
		other := &orm.CorpAction{Sid: 8, ExMS: 10 * ormtest.AdjTestDay, Type: orm.CorpDividend, Cash: 1}
		n, err := adjust.On(q).SaveCorpActions(ctx, append([]*orm.CorpAction{want[2], other}, want[:2]...))
		if err != nil || n != 4 {
			t.Fatalf("first save wrote %d rows, err=%v", n, err)
		}
		// every column, ascending by ex time then type, only the asked instrument
		if got := adjusttest.ListActions(t, q, 7, 0, 0); !reflect.DeepEqual(got, []orm.CorpAction{*want[0], *want[1], *want[2]}) {
			t.Fatalf("stored actions = %+v", got)
		}
		if got := adjusttest.ListActions(t, q, 7, 10*ormtest.AdjTestDay, 30*ormtest.AdjTestDay); len(got) != 2 || got[1].Type != orm.CorpSplit {
			t.Fatalf("range [start, end) = %+v", got)
		}
		if got := adjusttest.ListActions(t, q, 7, 10*ormtest.AdjTestDay+1, 0); len(got) != 1 || got[0].Type != orm.CorpRights {
			t.Fatalf("open range = %+v", got)
		}

		// unchanged rows are not rewritten
		writes := db.Execs(table)
		if n, err := adjust.On(q).SaveCorpActions(ctx, ormtest.AdjTestActions(7)); err != nil || n != 0 || db.Execs(table) != writes {
			t.Fatalf("repeated save wrote %d rows (%d statements), err=%v", n, db.Execs(table)-writes, err)
		}
		// a changed fact writes that action only
		changed := *want[0]
		changed.Cash = 0.4
		if n, err := adjust.On(q).SaveCorpActions(ctx, []*orm.CorpAction{&changed, want[1]}); err != nil || n != 1 {
			t.Fatalf("changed save wrote %d rows, err=%v", n, err)
		}
		if got := adjusttest.ListActions(t, q, 7, 0, 0); got[0].Cash != 0.4 || len(got) != 3 {
			t.Fatalf("after change = %+v", got)
		}
		if quest {
			if v := db.ActionVersions(7, changed.Key()); v != 2 {
				t.Fatalf("questdb keeps %d versions of the changed action, want 2", v)
			}
			if v := db.ActionVersions(7, want[1].Key()); v != 1 {
				t.Fatalf("questdb rewrote an unchanged action: %d versions", v)
			}
		}

		// removal is a tombstone: the row stays, readers do not see it
		if n, err := adjust.On(q).DelCorpActions(ctx, 7, want[1].Key(), orm.CorpActionKey{ExMS: 99, Type: orm.CorpSplit}); err != nil || n != 1 {
			t.Fatalf("delete removed %d rows, err=%v", n, err)
		}
		if got := adjusttest.ListActions(t, q, 7, 0, 0); len(got) != 2 || got[0].Type != orm.CorpDividend || got[1].Type != orm.CorpRights {
			t.Fatalf("after delete = %+v", got)
		}
		tomb := false
		for _, row := range db.CurrentActions(7) {
			tomb = tomb || (row.Key() == want[1].Key() && row.Deleted && row.Ratio == 1.5)
		}
		if !tomb {
			t.Fatalf("the removed action has no tombstone row: %+v", db.CurrentActions(7))
		}
		if n, err := adjust.On(q).DelCorpActions(ctx, 7, want[1].Key()); err != nil || n != 0 {
			t.Fatalf("deleting a removed action wrote %d rows, err=%v", n, err)
		}
		// saving a removed action makes it live again
		if n, err := adjust.On(q).SaveCorpActions(ctx, []*orm.CorpAction{want[1]}); err != nil || n != 1 {
			t.Fatalf("revive wrote %d rows, err=%v", n, err)
		}
		if got := adjusttest.ListActions(t, q, 7, 0, 0); len(got) != 3 {
			t.Fatalf("after revive = %+v", got)
		}
		if quest {
			if v := db.ActionVersions(7, want[1].Key()); v != 3 {
				t.Fatalf("questdb versions of the removed and revived action = %d, want 3", v)
			}
		}

		// purge by time range, the corporate-action part of deleting an instrument's data
		if n, err := adjust.On(q).PurgeCorpActions(ctx, 7, 20*ormtest.AdjTestDay, 0); err != nil || n != 1 {
			t.Fatalf("range purge removed %d rows, err=%v", n, err)
		}
		if n, err := adjust.On(q).PurgeCorpActions(ctx, 7, 0, 0); err != nil || n != 2 {
			t.Fatalf("full purge removed %d rows, err=%v", n, err)
		}
		if got := adjusttest.ListActions(t, q, 7, 0, 0); len(got) != 0 {
			t.Fatalf("after purge = %+v", got)
		}
		if got := adjusttest.ListActions(t, q, 8, 0, 0); len(got) != 1 {
			t.Fatalf("purge touched another instrument: %+v", got)
		}
	})
}

func TestSaveCorpActionsRejectsInvalidActionsBeforeWriting(t *testing.T) {
	env := adjusttest.NewAdjTestEnv(t, true, 3)
	for name, item := range map[string]*orm.CorpAction{
		"no sid":           {ExMS: 1, Type: orm.CorpSplit, Ratio: 2},
		"no ex time":       {Sid: 1, Type: orm.CorpSplit, Ratio: 2},
		"unknown type":     {Sid: 1, ExMS: 1, Type: "merger", Ratio: 2},
		"split without":    {Sid: 1, ExMS: 1, Type: orm.CorpSplit},
		"dividend without": {Sid: 1, ExMS: 1, Type: orm.CorpDividend},
		"rights without":   {Sid: 1, ExMS: 1, Type: orm.CorpRights, Cash: 3},
	} {
		good := &orm.CorpAction{Sid: 1, ExMS: 5, Type: orm.CorpSplit, Ratio: 2}
		if _, err := adjust.On(env.Q).SaveCorpActions(context.Background(), []*orm.CorpAction{good, item}); err == nil || err.Code != core.ErrBadConfig {
			t.Fatalf("%s: err = %v", name, err)
		}
	}
	if len(env.Db.Log) != 0 {
		t.Fatalf("an invalid batch reached the database: %v", env.Db.Log)
	}
}

func TestSaveCorpActionsQuestPollsUntilTheVersionsAreVisible(t *testing.T) {
	env := adjusttest.NewAdjTestEnv(t, true, 5)
	env.Db.ApplyAfter = 2 // the first two probes still miss the inserted versions
	if n, err := adjust.On(env.Q).SaveCorpActions(context.Background(), ormtest.AdjTestActions(7)); err != nil || n != 3 {
		t.Fatalf("save wrote %d rows, err=%v", n, err)
	}
	if env.Db.ActionProbes != 3 {
		t.Fatalf("visibility polls = %d, want 3", env.Db.ActionProbes)
	}
	if got := adjusttest.ListActions(t, env.Q, 7, 0, 0); len(got) != 3 {
		t.Fatalf("visible actions = %+v", got)
	}
	// versions are strictly increasing in write order
	for i := 1; i < len(env.Db.Actions); i++ {
		if !env.Db.Actions[i].Ts.After(env.Db.Actions[i-1].Ts) {
			t.Fatalf("version %d does not follow version %d", i, i-1)
		}
	}
}

func TestSaveCorpActionsQuestVisibilityTimeoutKeepsRowsAndRetryWritesNothing(t *testing.T) {
	env := adjusttest.NewAdjTestEnv(t, true, 3)
	ctx, db := context.Background(), env.Db
	db.ApplyAfter = -1 // the WAL never applies inside the wait
	n, err := adjust.On(env.Q).SaveCorpActions(ctx, ormtest.AdjTestActions(7))
	ormtest.RequireAdjErr(t, err, core.ErrDbReadFail, "table=corp_action_q sid=7")
	if n != 3 || db.ActionProbes != 3 {
		t.Fatalf("written=%d polls=%d, want 3 rows and the whole wait budget of 3", n, db.ActionProbes)
	}
	if len(db.PendingActions) != 3 || db.Execs(storage.CorpActionTableQ) != 1 {
		t.Fatalf("a timeout must keep the written versions and write nothing else: pending=%d log=%v", len(db.PendingActions), db.Log)
	}
	for _, v := range db.PendingActions {
		if v.Row.Deleted {
			t.Fatalf("timeout rolled a version back with a tombstone: %+v", v.Row)
		}
	}

	// While the WAL is still behind, a second writer must not plan from the empty read.
	db.WalLag[storage.CorpActionTableQ] = -1
	_, err = adjust.On(env.Q).SaveCorpActions(ctx, ormtest.AdjTestActions(7))
	ormtest.RequireAdjErr(t, err, core.ErrDbReadFail, "WAL not applied before timeout: table=corp_action_q sid=7")
	if _, err = adjust.On(env.Q).DelCorpActions(ctx, 7, ormtest.AdjTestActions(7)[0].Key()); err == nil {
		t.Fatal("a removal planned from an unapplied WAL")
	}
	if db.Execs(storage.CorpActionTableQ) != 1 {
		t.Fatalf("a writer planned from an unapplied WAL: %v", db.Log)
	}

	// The WAL applies later. The retry finds the rows and writes nothing.
	db.WalLag[storage.CorpActionTableQ] = 0
	db.Apply()
	if n, err := adjust.On(env.Q).SaveCorpActions(ctx, ormtest.AdjTestActions(7)); err != nil || n != 0 || db.Execs(storage.CorpActionTableQ) != 1 {
		t.Fatalf("retry wrote %d rows (log %v), err=%v", n, db.Log, err)
	}
	if got := adjusttest.ListActions(t, env.Q, 7, 0, 0); len(got) != 3 {
		t.Fatalf("after retry = %+v", got)
	}
}

func TestSaveCorpActionsQuestWaitsForAppliedWalAndRejectsSuspended(t *testing.T) {
	env := adjusttest.NewAdjTestEnv(t, true, 5)
	ctx, db := context.Background(), env.Db
	db.WalLag[storage.CorpActionTableQ] = 2
	if _, err := adjust.On(env.Q).SaveCorpActions(ctx, ormtest.AdjTestActions(7)); err != nil {
		t.Fatal(err)
	}
	if db.WalProbes[storage.CorpActionTableQ] < 3 {
		t.Fatalf("WAL polls before planning = %d, want at least 3", db.WalProbes[storage.CorpActionTableQ])
	}
	db.WalSuspended[storage.CorpActionTableQ] = true
	_, err := adjust.On(env.Q).SaveCorpActions(ctx, []*orm.CorpAction{{Sid: 7, ExMS: 50 * ormtest.AdjTestDay, Type: orm.CorpSplit, Ratio: 2}})
	ormtest.RequireAdjErr(t, err, core.ErrDbReadFail, "suspended")
	if db.Execs(storage.CorpActionTableQ) != 1 {
		t.Fatalf("wrote to a suspended table: %v", db.Log)
	}
}

func TestAdjustmentTablesAreRegisteredForBothBackends(t *testing.T) {
	if compacted := storage.CompactMeta(storage.CorpActionTableQ) != nil; compacted || !storage.IsVersionedTable(storage.CorpActionTableQ) {
		t.Fatalf("%s must be a versioned table that is never compacted", storage.CorpActionTableQ)
	}
	meta := storage.CompactMeta(adjust.AdjFactorTableQ)
	ok := meta != nil
	if !ok || !strings.Contains(meta.SelectCols, "share") {
		t.Fatalf("%s compaction must carry the share column: %+v", adjust.AdjFactorTableQ, meta)
	}
	qdb := storage.DdlQdbMigrations
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS corp_action_q (",
		"DEDUP UPSERT KEYS(sid, ex_ms, type, ts)",
		"ALTER TABLE adj_factors_q ADD COLUMN share DOUBLE",
		"TRUNCATE TABLE adj_factors_q",
	} {
		if !strings.Contains(qdb, want) {
			t.Fatalf("questdb migrations miss %q", want)
		}
	}
	// The create statement of adj_factors_q must not name share: a fresh database gets the column from the
	// ALTER step, and a column that exists already would fail that step.
	create := qdb[strings.Index(qdb, "CREATE TABLE IF NOT EXISTS adj_factors_q ("):]
	if create = create[:strings.Index(create, ";")]; strings.Contains(create, "share") {
		t.Fatalf("adj_factors_q is created with share and altered to add it:\n%s", create)
	}
	pg := storage.DdlPgMigrations
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS public.corp_action",
		"PRIMARY KEY (sid, ex_ms, type)",
		"ALTER TABLE public.adj_factors ADD COLUMN IF NOT EXISTS share float8 NOT NULL DEFAULT 1",
		"DELETE FROM public.adj_factors",
	} {
		if !strings.Contains(pg, want) {
			t.Fatalf("pg migrations miss %q", want)
		}
	}
	if !strings.Contains(storage.DdlPgSchema, `"share"    float8 NOT NULL DEFAULT 1`) {
		t.Fatal("pg base schema creates adj_factors without share")
	}
	// Steps run in file order and a step is skipped when a later one was applied: markers must ascend.
	marker := regexp.MustCompile(`(?m)^-- version (\d+)\s*$`)
	for name, ddl := range map[string]string{"questdb": qdb, "pg": pg} {
		last := int64(0)
		for _, m := range marker.FindAllStringSubmatch(ddl, -1) {
			v, _ := strconv.ParseInt(m[1], 10, 64)
			if v <= last {
				t.Fatalf("%s migrations: version %d follows version %d", name, v, last)
			}
			last = v
		}
	}
	// The purge step of old factor rows belongs to the same step as the new meaning.
	step := qdb[strings.Index(qdb, "-- version 9"):]
	if !strings.Contains(step, "TRUNCATE TABLE adj_factors_q") || !strings.Contains(step, "corp_action_q") {
		t.Fatalf("questdb version 9 is not the adjustment step:\n%s", step)
	}
	step = pg[strings.Index(pg, "-- version 14"):]
	if !strings.Contains(step, "DELETE FROM public.adj_factors") || !strings.Contains(step, "public.corp_action") {
		t.Fatalf("pg version 14 is not the adjustment step:\n%s", step)
	}
	// every statement of the QuestDB file is one the runner executes (a semicolon inside a comment would split one)
	for _, stmt := range storage.SplitQuestDBStatements(qdb) {
		upper := strings.ToUpper(stmt)
		known := false
		for _, prefix := range []string{"CREATE TABLE ", "ALTER TABLE ", "INSERT INTO ", "DROP TABLE IF EXISTS ", "TRUNCATE TABLE "} {
			known = known || strings.HasPrefix(upper, prefix)
		}
		if !known {
			t.Fatalf("migration text does not split into statements: %q", stmt)
		}
	}
}
