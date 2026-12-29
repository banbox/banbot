package storage

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// fakeProbe is a database of table row counts for the plan.
type fakeProbe struct {
	tables  map[string]int64
	version int64
	failFor map[string]error
}

func (p fakeProbe) exists(_ context.Context, table string) (bool, error) {
	_, ok := p.tables[table]
	return ok, nil
}

func (p fakeProbe) count(_ context.Context, table string) (int64, error) {
	if err := p.failFor[table]; err != nil {
		return 0, err
	}
	return p.tables[table], nil
}

func (p fakeProbe) applied(context.Context) (int64, error) { return p.version, nil }

func findStep(plan *MigrationPlan, version int64, kind StepKind, table string) *MigrationStep {
	for i, step := range plan.Steps {
		if step.Version == version && step.Kind == kind && (table == "" || (len(step.Tables) > 0 && step.Tables[0] == table)) {
			return &plan.Steps[i]
		}
	}
	return nil
}

func TestDescribeClassifiesTheEmbeddedMigrations(t *testing.T) {
	type want struct {
		kind        StepKind
		table       string
		destructive bool
	}
	cases := map[string]struct {
		versions []migrationVersion
		version  int64
		want     want
	}{
		"pg drop calendars":     {pgMigrationVersions(DdlPgMigrations), 12, want{StepDrop, "calendars", true}},
		"pg delete adj_factors": {pgMigrationVersions(DdlPgMigrations), 14, want{StepDelete, "adj_factors", true}},
		"pg drop sequence":      {pgMigrationVersions(DdlPgMigrations), 15, want{StepDrop, "", false}},
		"pg legacy rename":      {pgMigrationVersions(DdlPgMigrations), 6, want{StepRename, "calendars", true}},
		"pg kline column":       {pgMigrationVersions(DdlPgMigrations), 7, want{StepRename, "kline_1m", true}},
		"pg dedupe exsymbol":    {pgMigrationVersions(DdlPgMigrations), 1, want{StepDelete, "exsymbol", true}},
		"pg create instrument":  {pgMigrationVersions(DdlPgMigrations), 11, want{StepCreate, "instrument_sid_seq", false}},
		"quest drop calendars":  {questMigrationVersions(DdlQdbMigrations), 7, want{StepDrop, "calendars_q", true}},
		"quest truncate adj":    {questMigrationVersions(DdlQdbMigrations), 9, want{StepTruncate, "adj_factors_q", true}},
		"quest add column":      {questMigrationVersions(DdlQdbMigrations), 9, want{StepAlter, "adj_factors_q", false}},
	}
	for name, c := range cases {
		found := false
		for _, v := range c.versions {
			if v.Version != c.version {
				continue
			}
			for _, unit := range v.Units {
				info := unit.Describe()
				if info.Kind != c.want.kind || info.Destructive != c.want.destructive {
					continue
				}
				if c.want.table == "" || (len(info.Tables) > 0 && info.Tables[0] == c.want.table) {
					found = true
				}
			}
		}
		if !found {
			t.Errorf("%s: no unit of version %d is described as %+v", name, c.version, c.want)
		}
	}
}

func TestSplitPgStatements(t *testing.T) {
	script := `-- it's a comment; with a semicolon
SELECT 'a;b''c';
DO $$
BEGIN
  PERFORM 1; -- inner; comment
END
$$;
/* block; comment */
CREATE TABLE x (a int);
SELECT $1`
	got := splitPgStatements(script)
	if len(got) != 4 || got[0] != "SELECT 'a;b''c'" || !strings.HasPrefix(got[1], "DO $$") || !strings.HasSuffix(got[1], "$$") ||
		got[2] != "CREATE TABLE x (a int)" || got[3] != "SELECT $1" {
		t.Fatalf("statements = %q", got)
	}
}

func TestEveryEmbeddedPgSectionSplitsIntoNonEmptyUnits(t *testing.T) {
	for _, v := range pgMigrationVersions(DdlPgMigrations) {
		if v.err != nil {
			t.Fatal(v.err)
		}
		for i, u := range v.Units {
			if u.Seq != i+1 || u.Version != v.Version || (u.SQL == "") == (u.Hook == "") {
				t.Fatalf("version %d unit %d malformed: %+v", v.Version, i, u)
			}
		}
	}
	if n := len(pgMigrationVersions(DdlPgMigrations)[12].Units); n == 0 {
		t.Fatal("version 13 lost its hook unit")
	}
}

// plannedUnits are the (version, seq) pairs a plan describes, in order, with the hook's expanded steps merged.
func plannedUnits(plan *MigrationPlan) [][2]int64 {
	var out [][2]int64
	for _, step := range plan.Steps {
		if step.Version == 0 {
			continue
		}
		pair := [2]int64{step.Version, int64(step.Seq)}
		if len(out) == 0 || out[len(out)-1] != pair {
			out = append(out, pair)
		}
	}
	return out
}

// The plan of the QuestDB script and a run of the same script on the metadata fake describe the same units.
func TestQuestPlanMatchesApplyUnits(t *testing.T) {
	for _, start := range []int64{0, 4} {
		var ran [][2]int64
		st := newTestStorage(t, true, WithStorageOptions(func(o *StorageOptions) {
			o.Hooks.MigrationUnitApplied = func(v int64, seq int) { ran = append(ran, [2]int64{v, int64(seq)}) }
		}))
		db := &ormtest.MetadataMigrationDB{Exists: start == 4}
		if _, err := st.applyQuestDBMigrations(context.Background(), db, DdlQdbMigrations, start); err != nil {
			t.Fatal(err)
		}
		plan, err := st.planFor(context.Background(), fakeProbe{tables: map[string]int64{}, version: start}, "questdb", questMigrationVersions(DdlQdbMigrations))
		if err != nil {
			t.Fatal(err)
		}
		if got := plannedUnits(plan); !reflect.DeepEqual(got, ran) {
			t.Fatalf("start %d: plan units %v != applied units %v", start, got, ran)
		}
		if len(ran) == 0 {
			t.Fatal("no unit ran")
		}
	}
}

func TestPlanGateCountsDestructiveRows(t *testing.T) {
	st := newTestStorage(t, false)
	versions := pgMigrationVersions(DdlPgMigrations)
	plan := func(p fakeProbe) *MigrationPlan {
		t.Helper()
		out, err := st.planFor(context.Background(), p, "timescaledb", versions)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}

	fresh := plan(fakeProbe{tables: map[string]int64{}})
	if fresh.RequiresMigrate || len(fresh.Blocking()) != 0 {
		t.Fatalf("a fresh database needs no opt-in: %+v", fresh.Blocking())
	}

	// A database at version 13 with adjustment factors: only the version 14 DELETE needs the opt-in.
	data := plan(fakeProbe{tables: map[string]int64{"adj_factors": 42, "calendars": 0}, version: 13})
	blocking := data.Blocking()
	if len(blocking) != 1 || blocking[0].Version != 14 || blocking[0].Kind != StepDelete || *blocking[0].AffectedRows != 42 {
		t.Fatalf("blocking = %+v", blocking)
	}
	if got := data.Pending; !reflect.DeepEqual(got, []int64{14, 15, 16}) {
		t.Fatalf("pending = %v", got)
	}
	if s := findStep(data, 14, StepCreate, "corp_action"); s == nil || s.RequiresMigrate {
		t.Fatalf("CREATE TABLE must stay automatic: %+v", s)
	}

	// An empty table is not data: the same step passes.
	if empty := plan(fakeProbe{tables: map[string]int64{"adj_factors": 0}, version: 13}); empty.RequiresMigrate {
		t.Fatalf("an empty table must not need the opt-in: %+v", empty.Blocking())
	}

	// A count that cannot be read counts as "rows": never destructive on an unknown.
	unknown := plan(fakeProbe{tables: map[string]int64{"adj_factors": 0}, version: 13,
		failFor: map[string]error{"adj_factors": orm.NotVisibleError("wal not applied")}})
	if b := unknown.Blocking(); len(b) != 1 || b[0].AffectedRows != nil {
		t.Fatalf("unknown count must block with null rows: %+v", b)
	}
	err := MigrationRequiredErr(unknown.Blocking())
	if !errors.Is(err, orm.ErrMigrationRequired) || !strings.Contains(err.Error(), "unknown rows") {
		t.Fatalf("error = %v", err)
	}
}

func TestPlanListsTheBarRenameHook(t *testing.T) {
	st := newTestStorage(t, true)
	plan, err := st.planFor(context.Background(), fakeProbe{
		tables:  map[string]int64{"kline_1m": 5, "kline_1h": 0, "bar_crypto_1h": 0},
		version: 7,
	}, "questdb", questMigrationVersions(DdlQdbMigrations))
	if err != nil {
		t.Fatal(err)
	}
	rename := findStep(plan, 8, StepRename, "kline_1m")
	if rename == nil || !rename.RequiresMigrate || *rename.AffectedRows != 5 {
		t.Fatalf("rename of kline_1m = %+v", rename)
	}
	if drop := findStep(plan, 8, StepDrop, "bar_crypto_1h"); drop == nil || drop.RequiresMigrate {
		t.Fatalf("drop of the empty target = %+v", drop)
	}
	if findStep(plan, 8, StepRename, "kline_5m") != nil {
		t.Fatal("a table that does not exist must not be renamed")
	}
}

// questWalDB scripts the WAL state of one QuestDB table: it reports pending rows for the first `pending` polls.
type questWalDB struct {
	rows    int64
	pending int
	polls   int
}

func (d *questWalDB) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	panic("the plan must not execute statements")
}
func (d *questWalDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("unexpected Query")
}
func (d *questWalDB) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	switch {
	case strings.Contains(sql, "wal_pending_row_count"):
		d.polls++
		pending := int64(0)
		if d.polls <= d.pending {
			pending = 7
		}
		return ormtest.MetricsRow(d.rows, pending, 5, 5, false)
	case strings.Contains(sql, "FROM tables()"):
		return ormtest.CountRow(1) // the table exists
	}
	return ormtest.CountRow(d.rows)
}

// A QuestDB count taken while the WAL still holds rows must never read as an empty table: the plan waits for the
// WAL, and when it does not settle in time the rows are unknown and the step needs the opt-in.
func TestQuestPlanCountWaitsForWalAndTimeoutKeepsTheGate(t *testing.T) {
	step := func(db *questWalDB, polls int) MigrationStep {
		st := newTestStorage(t, true, WithVisibilityPoll(ormtest.ScriptedPoll(polls)))
		s := MigrationStep{Kind: StepTruncate, Tables: []string{"adj_factors_q"}, Destructive: true}
		st.estimate(context.Background(), questProbe{st, db}, &s)
		return s
	}

	settled := step(&questWalDB{rows: 9, pending: 2}, 5)
	if settled.AffectedRows == nil || *settled.AffectedRows != 9 || !settled.RequiresMigrate {
		t.Fatalf("a count after the WAL applied = %+v", settled)
	}
	// Pending rows on every poll: the table looks empty to a naive count (rows=0) but must stay gated.
	stuck := step(&questWalDB{rows: 0, pending: 100}, 3)
	if stuck.AffectedRows != nil || !stuck.RequiresMigrate {
		t.Fatalf("a WAL that never applied must leave the rows unknown and gated: %+v", stuck)
	}
	empty := step(&questWalDB{rows: 0}, 3)
	if empty.AffectedRows == nil || *empty.AffectedRows != 0 || empty.RequiresMigrate {
		t.Fatalf("an applied empty table passes: %+v", empty)
	}
}

// With auto_create off nothing is created: a database holding no banbot schema is a migration-required
// refusal (db_migration_required), not a schema-mismatch error from the first table read. Both backends share
// the check; it only reads.
func TestRequireSchemaPresent(t *testing.T) {
	ctx := context.Background()
	err := requireSchemaPresent(ctx, fakeProbe{tables: map[string]int64{"unrelated": 1}})
	if !errors.Is(err, orm.ErrMigrationRequired) || !strings.Contains(err.Error(), "db-migrate") {
		t.Fatalf("empty database: %v", err)
	}
	for _, table := range []string{"schema_migrations", "instrument"} {
		if err := requireSchemaPresent(ctx, fakeProbe{tables: map[string]int64{table: 0}}); err != nil {
			t.Fatalf("%s present: %v", table, err)
		}
	}
	// a probe failure is a read failure, never the refusal (nothing may conclude "empty" from an error)
	if err := requireSchemaPresent(ctx, failingExistsProbe{}); err == nil || errors.Is(err, orm.ErrMigrationRequired) {
		t.Fatalf("probe failure: %v", err)
	}
}

type failingExistsProbe struct{ fakeProbe }

func (failingExistsProbe) exists(context.Context, string) (bool, error) {
	return false, errors.New("connection reset")
}
