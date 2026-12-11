package orm

import (
	"context"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

const adjTestDay = int64(86_400_000)

func adjTestActions(sid int32) []*CorpAction {
	return []*CorpAction{
		{Sid: sid, ExMS: 10 * adjTestDay, Type: CorpDividend, Cash: 0.35, Currency: "CNY", PayMS: 12 * adjTestDay},
		{Sid: sid, ExMS: 10 * adjTestDay, Type: CorpSplit, Ratio: 1.5},
		{Sid: sid, ExMS: 30 * adjTestDay, Type: CorpRights, Ratio: 0.3, Cash: 8.2, Currency: "CNY", PayMS: 31 * adjTestDay},
	}
}

func requireAdjErr(t *testing.T, err *errs.Error, code int, text string) {
	t.Helper()
	if err == nil || err.Code != code || !strings.Contains(err.Short(), text) {
		t.Fatalf("error = %v, want code %d containing %q", err, code, text)
	}
}

func listActions(t *testing.T, q *Queries, sid int32, startMS, endMS int64) []CorpAction {
	t.Helper()
	items, err := q.ListCorpActions(context.Background(), sid, startMS, endMS)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]CorpAction, 0, len(items))
	for _, item := range items {
		out = append(out, *item)
	}
	return out
}

func TestCorpActionsRoundTripIdempotentSaveAndTombstones(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjTestEnv(t, quest, 5)
		ctx, q, db := context.Background(), env.q, env.db
		table := corpActionTablePg
		if quest {
			table = corpActionTableQ
		}
		want := adjTestActions(7)
		other := &CorpAction{Sid: 8, ExMS: 10 * adjTestDay, Type: CorpDividend, Cash: 1}
		n, err := q.SaveCorpActions(ctx, append([]*CorpAction{want[2], other}, want[:2]...))
		if err != nil || n != 4 {
			t.Fatalf("first save wrote %d rows, err=%v", n, err)
		}
		// every column, ascending by ex time then type, only the asked instrument
		if got := listActions(t, q, 7, 0, 0); !reflect.DeepEqual(got, []CorpAction{*want[0], *want[1], *want[2]}) {
			t.Fatalf("stored actions = %+v", got)
		}
		if got := listActions(t, q, 7, 10*adjTestDay, 30*adjTestDay); len(got) != 2 || got[1].Type != CorpSplit {
			t.Fatalf("range [start, end) = %+v", got)
		}
		if got := listActions(t, q, 7, 10*adjTestDay+1, 0); len(got) != 1 || got[0].Type != CorpRights {
			t.Fatalf("open range = %+v", got)
		}

		// unchanged rows are not rewritten
		writes := db.execs(table)
		if n, err := q.SaveCorpActions(ctx, adjTestActions(7)); err != nil || n != 0 || db.execs(table) != writes {
			t.Fatalf("repeated save wrote %d rows (%d statements), err=%v", n, db.execs(table)-writes, err)
		}
		// a changed fact writes that action only
		changed := *want[0]
		changed.Cash = 0.4
		if n, err := q.SaveCorpActions(ctx, []*CorpAction{&changed, want[1]}); err != nil || n != 1 {
			t.Fatalf("changed save wrote %d rows, err=%v", n, err)
		}
		if got := listActions(t, q, 7, 0, 0); got[0].Cash != 0.4 || len(got) != 3 {
			t.Fatalf("after change = %+v", got)
		}
		if quest {
			if v := db.actionVersions(7, changed.Key()); v != 2 {
				t.Fatalf("questdb keeps %d versions of the changed action, want 2", v)
			}
			if v := db.actionVersions(7, want[1].Key()); v != 1 {
				t.Fatalf("questdb rewrote an unchanged action: %d versions", v)
			}
		}

		// removal is a tombstone: the row stays, readers do not see it
		if n, err := q.DelCorpActions(ctx, 7, want[1].Key(), CorpActionKey{ExMS: 99, Type: CorpSplit}); err != nil || n != 1 {
			t.Fatalf("delete removed %d rows, err=%v", n, err)
		}
		if got := listActions(t, q, 7, 0, 0); len(got) != 2 || got[0].Type != CorpDividend || got[1].Type != CorpRights {
			t.Fatalf("after delete = %+v", got)
		}
		tomb := false
		for _, row := range db.currentActions(7) {
			tomb = tomb || (row.Key() == want[1].Key() && row.deleted && row.Ratio == 1.5)
		}
		if !tomb {
			t.Fatalf("the removed action has no tombstone row: %+v", db.currentActions(7))
		}
		if n, err := q.DelCorpActions(ctx, 7, want[1].Key()); err != nil || n != 0 {
			t.Fatalf("deleting a removed action wrote %d rows, err=%v", n, err)
		}
		// saving a removed action makes it live again
		if n, err := q.SaveCorpActions(ctx, []*CorpAction{want[1]}); err != nil || n != 1 {
			t.Fatalf("revive wrote %d rows, err=%v", n, err)
		}
		if got := listActions(t, q, 7, 0, 0); len(got) != 3 {
			t.Fatalf("after revive = %+v", got)
		}
		if quest {
			if v := db.actionVersions(7, want[1].Key()); v != 3 {
				t.Fatalf("questdb versions of the removed and revived action = %d, want 3", v)
			}
		}

		// purge by time range, the corporate-action part of deleting an instrument's data
		if n, err := q.PurgeCorpActions(ctx, 7, 20*adjTestDay, 0); err != nil || n != 1 {
			t.Fatalf("range purge removed %d rows, err=%v", n, err)
		}
		if n, err := q.PurgeCorpActions(ctx, 7, 0, 0); err != nil || n != 2 {
			t.Fatalf("full purge removed %d rows, err=%v", n, err)
		}
		if got := listActions(t, q, 7, 0, 0); len(got) != 0 {
			t.Fatalf("after purge = %+v", got)
		}
		if got := listActions(t, q, 8, 0, 0); len(got) != 1 {
			t.Fatalf("purge touched another instrument: %+v", got)
		}
	})
}

func TestSaveCorpActionsRejectsInvalidActionsBeforeWriting(t *testing.T) {
	env := newAdjTestEnv(t, true, 3)
	for name, item := range map[string]*CorpAction{
		"no sid":           {ExMS: 1, Type: CorpSplit, Ratio: 2},
		"no ex time":       {Sid: 1, Type: CorpSplit, Ratio: 2},
		"unknown type":     {Sid: 1, ExMS: 1, Type: "merger", Ratio: 2},
		"split without":    {Sid: 1, ExMS: 1, Type: CorpSplit},
		"dividend without": {Sid: 1, ExMS: 1, Type: CorpDividend},
		"rights without":   {Sid: 1, ExMS: 1, Type: CorpRights, Cash: 3},
	} {
		good := &CorpAction{Sid: 1, ExMS: 5, Type: CorpSplit, Ratio: 2}
		if _, err := env.q.SaveCorpActions(context.Background(), []*CorpAction{good, item}); err == nil || err.Code != core.ErrBadConfig {
			t.Fatalf("%s: err = %v", name, err)
		}
	}
	if len(env.db.log) != 0 {
		t.Fatalf("an invalid batch reached the database: %v", env.db.log)
	}
}

func TestSaveCorpActionsQuestPollsUntilTheVersionsAreVisible(t *testing.T) {
	env := newAdjTestEnv(t, true, 5)
	env.db.applyAfter = 2 // the first two probes still miss the inserted versions
	if n, err := env.q.SaveCorpActions(context.Background(), adjTestActions(7)); err != nil || n != 3 {
		t.Fatalf("save wrote %d rows, err=%v", n, err)
	}
	if env.db.actionProbes != 3 {
		t.Fatalf("visibility polls = %d, want 3", env.db.actionProbes)
	}
	if got := listActions(t, env.q, 7, 0, 0); len(got) != 3 {
		t.Fatalf("visible actions = %+v", got)
	}
	// versions are strictly increasing in write order
	for i := 1; i < len(env.db.actions); i++ {
		if !env.db.actions[i].ts.After(env.db.actions[i-1].ts) {
			t.Fatalf("version %d does not follow version %d", i, i-1)
		}
	}
}

func TestSaveCorpActionsQuestVisibilityTimeoutKeepsRowsAndRetryWritesNothing(t *testing.T) {
	env := newAdjTestEnv(t, true, 3)
	ctx, db := context.Background(), env.db
	db.applyAfter = -1 // the WAL never applies inside the wait
	n, err := env.q.SaveCorpActions(ctx, adjTestActions(7))
	requireAdjErr(t, err, core.ErrDbReadFail, "table=corp_action_q sid=7")
	if n != 3 || db.actionProbes != 3 {
		t.Fatalf("written=%d polls=%d, want 3 rows and the whole wait budget of 3", n, db.actionProbes)
	}
	if len(db.pendingActions) != 3 || db.execs(corpActionTableQ) != 1 {
		t.Fatalf("a timeout must keep the written versions and write nothing else: pending=%d log=%v", len(db.pendingActions), db.log)
	}
	for _, v := range db.pendingActions {
		if v.row.deleted {
			t.Fatalf("timeout rolled a version back with a tombstone: %+v", v.row)
		}
	}

	// While the WAL is still behind, a second writer must not plan from the empty read.
	db.walLag[corpActionTableQ] = -1
	_, err = env.q.SaveCorpActions(ctx, adjTestActions(7))
	requireAdjErr(t, err, core.ErrDbReadFail, "WAL not applied before timeout: table=corp_action_q sid=7")
	if _, err = env.q.DelCorpActions(ctx, 7, adjTestActions(7)[0].Key()); err == nil {
		t.Fatal("a removal planned from an unapplied WAL")
	}
	if db.execs(corpActionTableQ) != 1 {
		t.Fatalf("a writer planned from an unapplied WAL: %v", db.log)
	}

	// The WAL applies later. The retry finds the rows and writes nothing.
	db.walLag[corpActionTableQ] = 0
	db.apply()
	if n, err := env.q.SaveCorpActions(ctx, adjTestActions(7)); err != nil || n != 0 || db.execs(corpActionTableQ) != 1 {
		t.Fatalf("retry wrote %d rows (log %v), err=%v", n, db.log, err)
	}
	if got := listActions(t, env.q, 7, 0, 0); len(got) != 3 {
		t.Fatalf("after retry = %+v", got)
	}
}

func TestSaveCorpActionsQuestWaitsForAppliedWalAndRejectsSuspended(t *testing.T) {
	env := newAdjTestEnv(t, true, 5)
	ctx, db := context.Background(), env.db
	db.walLag[corpActionTableQ] = 2
	if _, err := env.q.SaveCorpActions(ctx, adjTestActions(7)); err != nil {
		t.Fatal(err)
	}
	if db.walProbes[corpActionTableQ] < 3 {
		t.Fatalf("WAL polls before planning = %d, want at least 3", db.walProbes[corpActionTableQ])
	}
	db.walSuspended[corpActionTableQ] = true
	_, err := env.q.SaveCorpActions(ctx, []*CorpAction{{Sid: 7, ExMS: 50 * adjTestDay, Type: CorpSplit, Ratio: 2}})
	requireAdjErr(t, err, core.ErrDbReadFail, "suspended")
	if db.execs(corpActionTableQ) != 1 {
		t.Fatalf("wrote to a suspended table: %v", db.log)
	}
}

func TestAdjustmentTablesAreRegisteredForBothBackends(t *testing.T) {
	if _, compacted := compactTables[corpActionTableQ]; compacted || !isVersionedTable(corpActionTableQ) {
		t.Fatalf("%s must be a versioned table that is never compacted", corpActionTableQ)
	}
	meta, ok := compactTables[adjFactorTableQ]
	if !ok || !strings.Contains(meta.SelectCols, "share") {
		t.Fatalf("%s compaction must carry the share column: %+v", adjFactorTableQ, meta)
	}
	qdb := ddlQdbMigrations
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
	pg := ddlPgMigrations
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
	if !strings.Contains(ddlPgSchema, `"share"    float8 NOT NULL DEFAULT 1`) {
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
	for _, stmt := range splitQuestDBStatements(qdb) {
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
