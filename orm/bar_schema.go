package orm

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	"github.com/banbox/banbot/orm/qdbx"

	"github.com/banbox/banexg/log"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.uber.org/zap"
)

// Physical schema of the bar table families (see bar_family.go). The DDL of both backends is generated from the
// family data: no bar table is declared in sql/*.sql. The tables are ensured at every schema setup, so a family
// or timeframe added to the registry needs no migration step.

// legacyBarTablePrefix is the table prefix of the single-family layout the bar families replace: kline_<tf>
// becomes the table of the default family.
const legacyBarTablePrefix = "kline_"

// legacyBarTable is the former table of a stored timeframe.
func legacyBarTable(timeFrame string) string {
	return legacyBarTablePrefix + timeFrame
}

// barTablePartition returns the QuestDB PARTITION BY unit of a bar table.
func barTablePartition(table string) (string, bool) {
	fam, tf, ok := ParseBarTable(table)
	if !ok {
		return "", false
	}
	part, err := fam.Partition(tf)
	if err != nil {
		return "", false
	}
	return part.Quest, true
}

func questBarColumnType(field BarField) (string, error) {
	switch field.Type {
	case "float":
		return "double", nil
	case "int":
		return "long", nil
	}
	return "", fmt.Errorf("bar column %s has unsupported type %q", field.Name, field.Type)
}

func pgBarColumnType(field BarField) (string, error) {
	switch field.Type {
	case "float":
		return "float8", nil
	case "int":
		return "int8", nil
	}
	return "", fmt.Errorf("bar column %s has unsupported type %q", field.Name, field.Type)
}

// questBarTableDDL is the QuestDB DDL of one family table: a WAL table deduplicated on (sid, ts), partitioned by
// the family's unit for the timeframe. Every data column is nullable (QuestDB has no NOT NULL).
func questBarTableDDL(fam *BarFamily, timeFrame string) (string, error) {
	part, err := fam.Partition(timeFrame)
	if err != nil {
		return "", err
	}
	unit, err := qdbx.ValidatePartitionBy(part.Quest)
	if err != nil {
		return "", fmt.Errorf("bar table %s: %w", fam.Table(timeFrame), err)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "create table if not exists %s (\n  sid int,\n  ts timestamp", fam.Table(timeFrame))
	for _, field := range fam.Fields {
		typ, err := questBarColumnType(field)
		if err != nil {
			return "", err
		}
		fmt.Fprintf(&b, ",\n  %s %s", field.Name, typ)
	}
	fmt.Fprintf(&b, "\n) timestamp(ts) partition by %s WAL dedup upsert keys(sid, ts)", unit)
	return b.String(), nil
}

// ensureQuestBarTables creates the missing bar tables of every family.
func ensureQuestBarTables(ctx context.Context, db questExecer) error {
	for _, fam := range BarFamilies() {
		for _, tf := range StoredKlineTimeframes() {
			ddl, err := questBarTableDDL(fam, tf)
			if err != nil {
				return err
			}
			if _, err := db.Exec(ctx, ddl); err != nil {
				return fmt.Errorf("create %s: %w", fam.Table(tf), err)
			}
		}
	}
	return nil
}

// pgBarTableDDL is the PostgreSQL DDL of one family table (a plain table: see pgBarHypertableSQL). The OHLCV
// columns are NOT NULL, ZeroFill columns NOT NULL DEFAULT 0, every other column nullable.
func pgBarTableDDL(fam *BarFamily, timeFrame string) ([]string, error) {
	table := fam.Table(timeFrame)
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE IF NOT EXISTS public.%s (\n  sid int4 NOT NULL,\n  time int8 NOT NULL", quoteIdent(table))
	for i, field := range fam.Fields {
		typ, err := pgBarColumnType(field)
		if err != nil {
			return nil, err
		}
		null := ""
		switch {
		case i < len(ohlcvBarFields):
			null = " NOT NULL"
		case field.ZeroFill:
			null = " NOT NULL DEFAULT 0"
		}
		fmt.Fprintf(&b, ",\n  %s %s%s", quoteIdent(field.Name), typ, null)
	}
	fmt.Fprintf(&b, ",\n  CONSTRAINT %s UNIQUE (sid, time)\n)", quoteIdent(table+"_sid_time_pkey"))
	return []string{
		b.String(),
		fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s ON public.%s USING btree (sid)", quoteIdent(table+"_sid_idx"), quoteIdent(table)),
	}, nil
}

// pgBarHypertableSQL turns a family table into a TimescaleDB hypertable chunked by the family's interval.
// Compression (segment by sid, policy after BarPartition.CompressMS) is applied by ensureTimescaleCompression.
func pgBarHypertableSQL(fam *BarFamily, timeFrame string) (string, error) {
	part, err := fam.Partition(timeFrame)
	if err != nil {
		return "", err
	}
	if part.ChunkMS <= 0 {
		return "", fmt.Errorf("bar table %s has no chunk interval", fam.Table(timeFrame))
	}
	return fmt.Sprintf("SELECT create_hypertable('public.%s', by_range('time', %d), if_not_exists => TRUE, migrate_data => TRUE)",
		fam.Table(timeFrame), part.ChunkMS), nil
}

// pgSchemaDB is the handle the PostgreSQL schema steps run on: a pool or the migration transaction.
type pgSchemaDB interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

// timescaleProber lets a schema handle answer the TimescaleDB questions itself (unit-test doubles of a server
// without the extension); the pool and the migration transaction use the catalog queries below.
type timescaleProber interface {
	TimescaleInstalled(ctx context.Context) (bool, error)
	TimescaleAvailable(ctx context.Context) (bool, error)
}

// pgTimescaleInstalled reports whether the timescaledb extension is installed in the database. Without it the
// bar tables are plain PostgreSQL tables and no compression is configured.
func pgTimescaleInstalled(ctx context.Context, db pgSchemaDB) (bool, error) {
	if prober, ok := db.(timescaleProber); ok {
		return prober.TimescaleInstalled(ctx)
	}
	var ok bool
	err := db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb')`).Scan(&ok)
	return ok, err
}

// pgTimescaleAvailable reports whether the server can install the timescaledb extension.
func pgTimescaleAvailable(ctx context.Context, db pgSchemaDB) (bool, error) {
	if prober, ok := db.(timescaleProber); ok {
		return prober.TimescaleAvailable(ctx)
	}
	var ok bool
	err := db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'timescaledb')`).Scan(&ok)
	return ok, err
}

// ensurePgTimescaleExtension installs the timescaledb extension when the server offers it. A PostgreSQL server
// without TimescaleDB is supported: its bar tables stay plain tables.
func ensurePgTimescaleExtension(ctx context.Context, db pgSchemaDB) error {
	ok, err := pgTimescaleAvailable(ctx, db)
	if err != nil {
		return err
	}
	if !ok {
		log.Warn("timescaledb extension is not available: bar tables are plain PostgreSQL tables")
		return nil
	}
	_, err = db.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS timescaledb`)
	return err
}

// ensurePgBarTables creates the missing bar tables of every family and, with TimescaleDB installed, makes each a
// hypertable.
func ensurePgBarTables(ctx context.Context, db pgSchemaDB) error {
	timescale, err := pgTimescaleInstalled(ctx, db)
	if err != nil {
		return err
	}
	hyper := make(map[string]bool)
	if timescale {
		rows, err := db.Query(ctx, `SELECT hypertable_name::text FROM timescaledb_information.hypertables
WHERE hypertable_schema = 'public'`)
		if err != nil {
			return err
		}
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				rows.Close()
				return err
			}
			hyper[name] = true
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
	}
	for _, fam := range BarFamilies() {
		for _, tf := range StoredKlineTimeframes() {
			table := fam.Table(tf)
			stmts, err := pgBarTableDDL(fam, tf)
			if err != nil {
				return err
			}
			if timescale && !hyper[table] {
				stmt, err := pgBarHypertableSQL(fam, tf)
				if err != nil {
					return err
				}
				stmts = append(stmts, stmt)
			}
			for _, stmt := range stmts {
				if _, err := db.Exec(ctx, stmt); err != nil {
					return fmt.Errorf("create %s: %w", table, err)
				}
			}
		}
	}
	return nil
}

// pgMigrationHooks are the Go steps of PostgreSQL migration versions. A hook runs inside the migration
// transaction after the SQL of its version section and before the version is recorded.
var pgMigrationHooks = map[int64]func(context.Context, pgSchemaDB) error{
	13: migratePgKlineToBarTables,
}

// migratePgKlineToBarTables renames the former kline_<tf> tables to the tables of the default bar family and
// rewrites the table names recorded in sranges. It runs in the migration transaction: all or nothing.
func migratePgKlineToBarTables(ctx context.Context, db pgSchemaDB) error {
	fam := BarFamilyFor("", "")
	exists := func(name string) (bool, error) {
		var ok bool
		err := db.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, "public."+quoteIdent(name)).Scan(&ok)
		return ok, err
	}
	for _, tf := range StoredKlineTimeframes() {
		source, target := legacyBarTable(tf), fam.Table(tf)
		ok, err := exists(source)
		if err != nil {
			return err
		}
		if ok {
			targetExists, err := exists(target)
			if err != nil {
				return err
			}
			if targetExists {
				// Only an empty target may be replaced: rows in both tables need a manual decision.
				var hasRows bool
				if err := db.QueryRow(ctx, fmt.Sprintf(`SELECT EXISTS (SELECT 1 FROM public.%s)`, quoteIdent(target))).Scan(&hasRows); err != nil {
					return err
				}
				if hasRows {
					return fmt.Errorf("cannot migrate %s: %s already exists and holds rows", source, target)
				}
				if _, err := db.Exec(ctx, fmt.Sprintf(`DROP TABLE public.%s`, quoteIdent(target))); err != nil {
					return err
				}
			}
			stmts := []string{
				fmt.Sprintf(`ALTER TABLE public.%s RENAME TO %s`, quoteIdent(source), quoteIdent(target)),
				fmt.Sprintf(`ALTER INDEX IF EXISTS public.%s RENAME TO %s`, quoteIdent(source+"_sid_idx"), quoteIdent(target+"_sid_idx")),
			}
			// The unique constraint is renamed through its index, which works for constraints and bare
			// unique indexes alike (legacy databases have either).
			stmts = append(stmts, fmt.Sprintf(`ALTER INDEX IF EXISTS public.%s RENAME TO %s`,
				quoteIdent(source+"_sid_time_pkey"), quoteIdent(target+"_sid_time_pkey")))
			for _, stmt := range stmts {
				if _, err := db.Exec(ctx, stmt); err != nil {
					return fmt.Errorf("migrate %s: %w", source, err)
				}
			}
		}
		if _, err := db.Exec(ctx, `UPDATE public.sranges SET tbl = $1 WHERE tbl = $2`, target, source); err != nil {
			return fmt.Errorf("rewrite sranges of %s: %w", source, err)
		}
	}
	return nil
}

// questMigrationHooks are the Go steps of QuestDB migration versions. A hook runs after the SQL of its version
// section and before the version marker is written, so a failed or timed-out hook is retried at the next start:
// every hook must be idempotent.
var questMigrationHooks = map[int64]func(ctx context.Context, s *Storage, db compactDB) error{
	8: migrateQuestKlineToBarTables,
}

// migrateQuestKlineToBarTables turns the former kline_<tf> tables into the tables of the default bar family and
// rewrites the table names recorded in sranges_q.
func migrateQuestKlineToBarTables(ctx context.Context, s *Storage, db compactDB) error {
	fam := BarFamilyFor("", "")
	for _, tf := range StoredKlineTimeframes() {
		source, target := legacyBarTable(tf), fam.Table(tf)
		if err := s.renameQuestBarTable(ctx, db, source, target); err != nil {
			return fmt.Errorf("migrate %s to %s: %w", source, target, err)
		}
		if err := s.rewriteQuestSRangesTable(ctx, db, source, target); err != nil {
			return fmt.Errorf("rewrite sranges_q of %s: %w", source, err)
		}
	}
	return nil
}

// questStableSidCounts returns the per-sid row counts of a WAL table read between two observations of the same
// fully applied WAL transaction, so the counts are not a view of a table that is still catching up.
func (s *Storage) questStableSidCounts(ctx context.Context, db compactDB, table string) (map[int32]int64, error) {
	txn, err := s.waitForCompactWalApplied(ctx, db, table)
	if err != nil {
		return nil, err
	}
	counts, err := qdbx.QueryCounts(ctx, db, table, "sid", "")
	if err != nil {
		return nil, err
	}
	after, applied, _, err := compactWalApplied(ctx, db, table)
	if err != nil {
		return nil, err
	}
	if !applied || after != txn {
		return nil, fmt.Errorf("table %s changed while it was inspected (wal txn %d -> %d)", table, txn, after)
	}
	return counts, nil
}

// renameQuestBarTable renames source to target when source exists. A rename moves no rows, but the WAL rules
// still hold: the source must be fully applied before it is counted, an existing target is dropped only after
// it is verified empty on an applied WAL, and the renamed table must show the source's per-sid counts before
// the step succeeds. On any failure or timeout nothing is dropped and the caller leaves the version unrecorded.
func (s *Storage) renameQuestBarTable(ctx context.Context, db compactDB, source, target string) error {
	exists, err := qdbx.TableExists(ctx, db, source)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	for _, table := range []string{source, target} {
		unlock, acquired, err := s.tryLockTableWrite(table)
		if err != nil {
			return err
		}
		if !acquired {
			return fmt.Errorf("table %s is in use by another process", table)
		}
		defer unlock()
	}
	want, err := s.questStableSidCounts(ctx, db, source)
	if err != nil {
		return err
	}
	targetExists, err := qdbx.TableExists(ctx, db, target)
	if err != nil {
		return err
	}
	if targetExists {
		have, err := s.questStableSidCounts(ctx, db, target)
		if err != nil {
			return err
		}
		if len(have) > 0 {
			return fmt.Errorf("%s already exists and holds rows of %d instruments: merge or remove it manually", target, len(have))
		}
		if _, err := db.Exec(ctx, fmt.Sprintf("DROP TABLE %s", quoteIdent(target))); err != nil {
			return err
		}
		gone, err := s.waitVerify(ctx, func() (bool, error) {
			still, err := qdbx.TableExists(ctx, db, target)
			return !still, err
		})
		if err != nil {
			return err
		}
		if !gone {
			return fmt.Errorf("empty table %s is still listed after its drop (timeout %s)", target, s.visibility().Verify().Timeout)
		}
	}
	if err := qdbx.RenameTable(ctx, db, source, target); err != nil {
		return err
	}
	var got map[int32]int64
	ok, err := s.waitVerify(ctx, func() (bool, error) {
		renamed, err := qdbx.TableExists(ctx, db, target)
		if err != nil || !renamed {
			return false, err
		}
		got, err = qdbx.QueryCounts(ctx, db, target, "sid", "")
		if err != nil {
			return false, err
		}
		return reflect.DeepEqual(got, want), nil
	})
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("renamed table %s does not show the rows of %s before timeout %s: instruments got=%d want=%d",
			target, source, s.visibility().Verify().Timeout, len(got), len(want))
	}
	log.Info("bar table migrated", zap.String("from", source), zap.String("to", target), zap.Int("instruments", len(want)))
	return nil
}

// rewriteQuestSRangesTable renames the table recorded in the coverage rows of sranges_q, every version included
// (tombstones too, so LATEST BY keeps resolving the same row). The UPDATE is applied through the WAL: the step
// succeeds only once no row of the old name is visible any more. It is idempotent.
func (s *Storage) rewriteQuestSRangesTable(ctx context.Context, db compactDB, source, target string) error {
	if _, err := db.Exec(ctx, `UPDATE sranges_q SET tbl = $1 WHERE tbl = $2`, target, source); err != nil {
		return err
	}
	var left int64
	ok, err := s.waitVerify(ctx, func() (bool, error) {
		_, applied, suspended, err := compactWalApplied(ctx, db, "sranges_q")
		if err != nil {
			return false, err
		}
		if suspended {
			return false, fmt.Errorf("WAL table sranges_q is suspended")
		}
		if !applied {
			return false, nil
		}
		if err := db.QueryRow(ctx, `SELECT count(*) FROM sranges_q WHERE tbl = $1`, source).Scan(&left); err != nil {
			return false, err
		}
		return left == 0, nil
	})
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("sranges_q still shows %d rows of %s after timeout %s", left, source, s.visibility().Verify().Timeout)
	}
	return nil
}
