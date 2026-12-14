package storage

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
)

// MigrationPlanSchemaVersion is the version of the JSON shape of MigrationPlan.
const MigrationPlanSchemaVersion = 1

// MigrationStep is one step the schema setup would run, with the rows it would touch.
type MigrationStep struct {
	// Version is the migration version the step belongs to; 0 marks a step of the schema ensure phase that runs
	// at every setup (create-if-missing only).
	Version int64    `json:"version"`
	Seq     int      `json:"seq"`
	Kind    StepKind `json:"kind"`
	Tables  []string `json:"tables,omitempty"`
	// Destructive steps remove rows or tables, or rename data so that the previous version cannot read it.
	Destructive bool   `json:"destructive"`
	Description string `json:"description"`
	// Statement is the SQL of the step, whitespace collapsed and shortened.
	Statement string `json:"statement,omitempty"`
	// AffectedRows is the row count of the tables the step touches (an upper bound for DELETE with a
	// condition); null when it was not asked for or could not be read in time.
	AffectedRows *int64 `json:"affected_rows"`
	// RequiresMigrate marks a destructive step that touches rows (or whose count is unknown): it runs only when
	// database.migrate is set.
	RequiresMigrate bool `json:"requires_migrate"`
}

// MigrationPlan lists what EnsureSchema would run on the database, in execution order. Building it executes
// nothing and writes nothing.
type MigrationPlan struct {
	SchemaVersion  int             `json:"schema_version"`
	Backend        string          `json:"backend"`
	CurrentVersion int64           `json:"current_version"`
	TargetVersion  int64           `json:"target_version"`
	Pending        []int64         `json:"pending_versions"`
	Steps          []MigrationStep `json:"steps"`
	// RequiresMigrate is true when any step requires database.migrate.
	RequiresMigrate bool `json:"requires_migrate"`
}

// Blocking returns the steps that require database.migrate.
func (p *MigrationPlan) Blocking() []MigrationStep {
	var out []MigrationStep
	for _, step := range p.Steps {
		if step.RequiresMigrate {
			out = append(out, step)
		}
	}
	return out
}

// migrationCountTimeout bounds one row count of the plan.
const migrationCountTimeout = 30 * time.Second

// tableProbe reads the existence and row count of tables.
type tableProbe interface {
	exists(ctx context.Context, table string) (bool, error)
	count(ctx context.Context, table string) (int64, error)
	// applied is the highest recorded migration version (0 on a database without schema_migrations).
	applied(ctx context.Context) (int64, error)
}

type pgProbe struct{ s *Storage }

func (p pgProbe) exists(ctx context.Context, table string) (bool, error) {
	var ok bool
	err := p.s.pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, "public."+QuoteIdent(table)).Scan(&ok)
	return ok, err
}

func (p pgProbe) count(ctx context.Context, table string) (int64, error) {
	var n int64
	err := p.s.pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM public.%s`, QuoteIdent(table))).Scan(&n)
	return n, err
}

type questProbe struct {
	s  *Storage
	db compactDB
}

func (p questProbe) exists(ctx context.Context, table string) (bool, error) {
	return qdbx.TableExists(ctx, p.db, table)
}

// count reads a table only after its WAL is fully applied: a count taken while rows are still in the WAL would
// look like an empty table and let a destructive step pass the gate. A WAL that does not settle in time is an
// error (unknown count), never a zero.
func (p questProbe) count(ctx context.Context, table string) (int64, error) {
	applied, err := p.s.waitVerify(ctx, func() (bool, error) {
		_, done, suspended, err := compactWalApplied(ctx, p.db, table)
		if err != nil {
			if IsNotFound(err) {
				return true, nil // not a WAL table: nothing is pending
			}
			return false, err
		}
		if suspended {
			return false, fmt.Errorf("WAL table %s is suspended", table)
		}
		return done, nil
	})
	if err != nil {
		return 0, err
	}
	if !applied {
		return 0, orm.NotVisibleError("WAL of %s not applied before the plan's count timed out", table)
	}
	var n int64
	err = p.db.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s`, QuoteIdent(table))).Scan(&n)
	return n, err
}

func statementText(sql string) string {
	text := strings.Join(strings.Fields(sql), " ")
	if len(text) > 240 {
		text = text[:240] + " ..."
	}
	return text
}

// PlanMigrations describes the schema setup EnsureSchema would run on this database. It reads the applied
// version and counts rows, and executes nothing: it works on a read-only Storage.
func (s *Storage) PlanMigrations(ctx context.Context) (*MigrationPlan, *errs.Error) {
	if s == nil || s.pool == nil {
		return nil, errs.NewMsg(core.ErrDbConnFail, "storage pool is not configured")
	}
	if s.QuestDB {
		return s.planFor(ctx, questProbe{s, s.pool}, "questdb", questMigrationVersions(DdlQdbMigrations))
	}
	return s.planFor(ctx, pgProbe{s}, "timescaledb", pgMigrationVersions(DdlPgMigrations))
}

// MigrationVersions lists the versions the embedded migration script of a backend defines, ascending.
func MigrationVersions(questDB bool) []int64 {
	versions := pgMigrationVersions(DdlPgMigrations)
	if questDB {
		versions = questMigrationVersions(DdlQdbMigrations)
	}
	out := make([]int64, 0, len(versions))
	for _, v := range versions {
		if v.err == nil && v.Version > 0 {
			out = append(out, v.Version)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// ExpectedSchemaVersion is the newest schema version this binary migrates a database of the backend to.
func ExpectedSchemaVersion(questDB bool) int64 {
	if versions := MigrationVersions(questDB); len(versions) > 0 {
		return versions[len(versions)-1]
	}
	return 0
}

// SchemaVersions says which schema version the database is at and which this binary expects.
type SchemaVersions struct {
	// Current is the highest applied migration version, 0 for a database without migrations.
	Current int64 `json:"current_version"`
	// Target is the newest version this binary migrates to (never below Current).
	Target int64 `json:"target_version"`
	// Pending are the versions above Current the binary would apply, ascending.
	Pending []int64 `json:"pending_versions"`
}

// UpToDate reports whether no migration is pending.
func (v SchemaVersions) UpToDate() bool { return len(v.Pending) == 0 }

// ReadSchemaVersions reads the applied version and compares it with the embedded scripts. It reads one row, counts
// nothing and writes nothing: it works on a read-only Storage (PlanMigrations is the heavier, per-step view).
func (s *Storage) ReadSchemaVersions(ctx context.Context) (*SchemaVersions, *errs.Error) {
	if s == nil || s.pool == nil {
		return nil, errs.NewMsg(core.ErrDbConnFail, "storage pool is not configured")
	}
	var probe tableProbe = pgProbe{s}
	if s.QuestDB {
		probe = questProbe{s, s.pool}
	}
	current, err := probe.applied(ctx)
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	out := &SchemaVersions{Current: current, Pending: []int64{}}
	for _, v := range MigrationVersions(s.QuestDB) {
		out.Target = max(out.Target, v)
		if v > current {
			out.Pending = append(out.Pending, v)
		}
	}
	out.Target = max(out.Target, current)
	return out, nil
}

// planFor describes the units of versions above the applied version, in the order the runners execute them.
func (s *Storage) planFor(ctx context.Context, probe tableProbe, backend string, versions []migrationVersion) (*MigrationPlan, *errs.Error) {
	current, err := probe.applied(ctx)
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	plan := &MigrationPlan{SchemaVersion: MigrationPlanSchemaVersion, Backend: backend, CurrentVersion: current,
		Pending: []int64{}, Steps: []MigrationStep{}}
	for _, v := range versions {
		if v.err != nil {
			return nil, NewDbErr(core.ErrDbReadFail, v.err)
		}
		plan.TargetVersion = max(plan.TargetVersion, v.Version)
		if v.Version <= current {
			continue
		}
		plan.Pending = append(plan.Pending, v.Version)
		for _, unit := range v.Units {
			steps, err := s.planUnit(ctx, probe, unit)
			if err != nil {
				return nil, NewDbErr(core.ErrDbReadFail, err)
			}
			plan.Steps = append(plan.Steps, steps...)
		}
	}
	plan.TargetVersion = max(plan.TargetVersion, current)
	plan.Steps = append(plan.Steps, s.ensurePhaseSteps()...)
	for _, step := range plan.Steps {
		plan.RequiresMigrate = plan.RequiresMigrate || step.RequiresMigrate
	}
	return plan, nil
}

func (p pgProbe) applied(ctx context.Context) (int64, error) { return appliedVersion(ctx, p, p.s.pool) }

func (p questProbe) applied(ctx context.Context) (int64, error) {
	return appliedVersion(ctx, p, p.db)
}

// rowQuerier is the part of a pool the applied-version read needs.
type rowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func appliedVersion(ctx context.Context, probe tableProbe, db rowQuerier) (int64, error) {
	ok, err := probe.exists(ctx, "schema_migrations")
	if err != nil || !ok {
		return 0, err
	}
	var cur *int64
	if err := db.QueryRow(ctx, `SELECT max(version) FROM schema_migrations`).Scan(&cur); err != nil {
		return 0, err
	}
	if cur == nil {
		return 0, nil
	}
	return *cur, nil
}

// planUnit describes one unit; a hook expands into the statements it would run.
func (s *Storage) planUnit(ctx context.Context, probe tableProbe, unit migrationUnit) ([]MigrationStep, error) {
	if unit.Hook != "" {
		return s.planBarHook(ctx, probe, unit)
	}
	info := unit.Describe()
	step := MigrationStep{Version: unit.Version, Seq: unit.Seq, Kind: info.Kind, Tables: info.Tables,
		Destructive: info.Destructive, Description: info.Description, Statement: statementText(unit.SQL)}
	s.estimate(ctx, probe, &step)
	return []MigrationStep{step}, nil
}

// planBarHook lists what the kline-to-bar hook does on this database: per existing kline_<tf> table a rename
// (and the drop of an empty target the hook replaces) and the rewrite of the sranges names.
func (s *Storage) planBarHook(ctx context.Context, probe tableProbe, unit migrationUnit) ([]MigrationStep, error) {
	sranges := "sranges"
	if s.QuestDB {
		sranges = "sranges_q"
	}
	var out []MigrationStep
	for _, pair := range legacyBarPairs() {
		ok, err := probe.exists(ctx, pair.Source)
		if err != nil {
			return nil, err
		}
		if ok {
			if targetExists, err := probe.exists(ctx, pair.Target); err != nil {
				return nil, err
			} else if targetExists {
				drop := MigrationStep{Version: unit.Version, Seq: unit.Seq, Kind: StepDrop, Tables: []string{pair.Target}, Destructive: true,
					Description: "drop the empty table " + pair.Target + " (refused when it holds rows)",
					Statement:   "DROP TABLE " + pair.Target}
				s.estimate(ctx, probe, &drop)
				out = append(out, drop)
			}
			rename := MigrationStep{Version: unit.Version, Seq: unit.Seq, Kind: StepRename, Tables: []string{pair.Source}, Destructive: true,
				Description: "rename " + pair.Source + " to " + pair.Target, Statement: "RENAME TABLE " + pair.Source + " TO " + pair.Target}
			s.estimate(ctx, probe, &rename)
			out = append(out, rename)
		}
		out = append(out, MigrationStep{Version: unit.Version, Seq: unit.Seq, Kind: StepUpdate, Tables: []string{sranges},
			Description: "rewrite table " + pair.Source + " to " + pair.Target + " in " + sranges})
	}
	return out, nil
}

// estimate fills AffectedRows of a destructive step and decides whether it needs database.migrate. Counts of
// tables that do not exist are zero; a count that fails or times out leaves the rows unknown, which counts as
// touching rows.
func (s *Storage) estimate(ctx context.Context, probe tableProbe, step *MigrationStep) {
	if !step.Destructive {
		return
	}
	var total int64
	for _, table := range step.Tables {
		n, err := countTable(ctx, probe, table)
		if err != nil {
			step.RequiresMigrate = true
			return
		}
		total += n
	}
	step.AffectedRows = &total
	step.RequiresMigrate = total != 0
}

func countTable(ctx context.Context, probe tableProbe, table string) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, migrationCountTimeout)
	defer cancel()
	ok, err := probe.exists(ctx, table)
	if err != nil || !ok {
		return 0, err
	}
	return probe.count(ctx, table)
}

// ensurePhaseSteps are the create-if-missing passes that follow the numbered migrations at every setup. They
// never touch existing data.
func (s *Storage) ensurePhaseSteps() []MigrationStep {
	var descs []string
	if s.QuestDB {
		descs = []string{
			"create the missing tables of the migration script (CREATE TABLE IF NOT EXISTS)",
			"create the missing bar tables of every bar family",
			"create the missing reference tables of the registered schema steps",
		}
	} else {
		descs = []string{
			"create the base schema when the database has none",
			"create the missing bar tables of every bar family and their hypertables",
			"create the missing reference tables of the registered schema steps",
			"apply the TimescaleDB compression settings",
		}
	}
	out := make([]MigrationStep, len(descs))
	for i, d := range descs {
		out[i] = MigrationStep{Version: 0, Seq: i + 1, Kind: StepCreate, Description: d}
	}
	return out
}

// requireMigrateOptIn is the destructive-step gate of EnsureSchema: it refuses a setup whose plan has steps that
// touch rows unless migrate is set. Nothing has run when it refuses.
func (s *Storage) requireMigrateOptIn(ctx context.Context, migrate bool) *errs.Error {
	if migrate {
		return nil
	}
	plan, err := s.PlanMigrations(ctx)
	if err != nil {
		return err
	}
	blocking := plan.Blocking()
	if len(blocking) == 0 {
		return nil
	}
	return MigrationRequiredErr(blocking)
}

// requireSchemaPresent refuses a database that holds no banbot schema (neither the migration ledger nor the
// instrument table) with orm.ErrMigrationRequired. It only reads: a table another process created a moment ago
// that is not visible yet makes this refuse, never act.
func (s *Storage) requireSchemaPresent(ctx context.Context) *errs.Error {
	if s == nil || s.pool == nil {
		return nil // no connection to inspect (a storage built around migration hooks)
	}
	var probe tableProbe = pgProbe{s}
	if s.QuestDB {
		probe = questProbe{s, s.pool}
	}
	return requireSchemaPresent(ctx, probe)
}

func requireSchemaPresent(ctx context.Context, probe tableProbe) *errs.Error {
	for _, table := range []string{"schema_migrations", "instrument"} {
		ok, err := probe.exists(ctx, table)
		if err != nil {
			return NewDbErr(core.ErrDbReadFail, err)
		}
		if ok {
			return nil
		}
	}
	return orm.DBErrorf(orm.ErrMigrationRequired, core.ErrDbReadFail,
		"the database has no banbot schema: set database.auto_create: true to create it on start, or run `banbot tool db-migrate --apply`")
}

// MigrationRequiredErr is the refusal of a schema setup whose destructive steps were not opted into.
func MigrationRequiredErr(blocking []MigrationStep) *errs.Error {
	parts := make([]string, 0, len(blocking))
	for _, step := range blocking {
		rows := "unknown rows"
		if step.AffectedRows != nil {
			rows = fmt.Sprintf("%d rows", *step.AffectedRows)
		}
		parts = append(parts, fmt.Sprintf("v%d: %s (%s)", step.Version, step.Description, rows))
	}
	return orm.DBErrorf(orm.ErrMigrationRequired, core.ErrDbExecFail,
		"schema upgrade needs destructive steps and was not run: %s; inspect them with `banbot tool db-migrate --plan`, back up the database, then set database.migrate: true or run `banbot tool db-migrate --apply`",
		strings.Join(parts, "; "))
}
