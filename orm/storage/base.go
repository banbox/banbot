package storage

import (
	"bufio"
	"context"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

type QuestExecer interface {
	Exec(context.Context, string, ...interface{}) (pgconn.CommandTag, error)
}

var (
	qdbMissingPartitionErrRe = regexp.MustCompile("Partition [`'\"]([^`'\"]+)[`'\"] does not exist in table [`'\"]([^`'\"]+)[`'\"] directory")
	qdbRepairStmtErrRe       = regexp.MustCompile(`(?i)ALTER TABLE ([A-Za-z0-9_]+) FORCE DROP PARTITION LIST ['"]([^'"]+)['"]`)
	qdbRepairTableNameRe     = regexp.MustCompile(`^[A-Za-z0-9_]+$`)
	qdbRepairPartitionRe     = regexp.MustCompile(`^[A-Za-z0-9:_.-]+$`)
)

//go:embed sql/qdb_migrations.sql
var DdlQdbMigrations string

//go:embed sql/pg_schema.sql
var DdlPgSchema string

//go:embed sql/pg_migrations.sql
var DdlPgMigrations string

const legacyPgCalendarRenameSQL = `DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'calendars' AND column_name = 'name'
    ) AND NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'calendars' AND column_name = 'market'
    ) THEN
        ALTER TABLE public.calendars RENAME COLUMN name TO market;
    END IF;
END
$$;`

func execMultiSQL(ctx context.Context, pool *pgxpool.Pool, sqlText string) error {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	// Use pgconn.Exec (simple query protocol) to avoid prepared-statement
	// restrictions on DDL statements (e.g. CREATE TABLE IF NOT EXISTS).
	mrr := conn.Conn().PgConn().Exec(ctx, sqlText)
	for mrr.NextResult() {
		_, err2 := mrr.ResultReader().Close()
		if err2 != nil {
			_ = mrr.Close()
			return err2
		}
	}
	return mrr.Close()
}

func IsQuestDuplicateColumnErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	// "column 'x' already exists": an ADD COLUMN that was applied by an earlier, interrupted run
	return strings.Contains(msg, "duplicate column") || (strings.Contains(msg, "column '") && strings.Contains(msg, "' already exists"))
}

// execMultiSQLTx executes multiple semicolon-separated SQL statements inside a pgx.Tx.
func execMultiSQLTx(ctx context.Context, tx pgx.Tx, sqlText string) error {
	// Use pgconn.Exec (simple query protocol) to avoid prepared-statement
	// restrictions on DDL statements.
	mrr := tx.Conn().PgConn().Exec(ctx, sqlText)
	for mrr.NextResult() {
		_, err := mrr.ResultReader().Close()
		if err != nil {
			_ = mrr.Close()
			return err
		}
	}
	return mrr.Close()
}

func pgConnPoolForConfig(ctx context.Context, dbCfg *config.DatabaseConfig, dataDir string, readOnly bool) (*pgxpool.Pool, bool, *errs.Error) {
	if dbCfg == nil {
		return nil, false, errs.NewMsg(core.ErrBadConfig, "database config is missing!")
	}
	poolCfg, err_ := pgxpool.ParseConfig(NormalizeDatabaseURL(dbCfg.Url))
	if err_ != nil {
		return nil, false, errs.New(core.ErrBadConfig, err_)
	}

	// Detect DB type from explicit config or port heuristic.
	questDB, backendKnown, backendErr := databaseBackendForPoolConfig(dbCfg, poolCfg)
	if backendErr != nil {
		return nil, false, errs.New(core.ErrBadConfig, backendErr)
	}
	port := uint16(0)
	if poolCfg.ConnConfig != nil {
		port = poolCfg.ConnConfig.Port
	}

	if questDB {
		// QuestDB uses the PostgreSQL wire protocol, but (unlike Postgres/TimescaleDB) it doesn't benefit from
		// pgx's statement cache when our SQL strings are dynamic. Disable the statement/describe cache and run
		// in non-caching exec mode to reduce per-query overhead (especially under concurrency).
		poolCfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeExec
		poolCfg.ConnConfig.StatementCacheCapacity = 0
		poolCfg.ConnConfig.DescriptionCacheCapacity = 0
		// In that mode parameters travel as text, and QuestDB reads pgx's boolean "t" as false.
		poolCfg.AfterConnect = registerQuestBoolCodec
	}

	if dbCfg.MaxPoolSize == 0 {
		dbCfg.MaxPoolSize = max(40, runtime.NumCPU()*4)
	} else if dbCfg.MaxPoolSize < 30 {
		log.Warn("max_pool_size < 30 may cause connection exhaustion and hang during batch downloads",
			zap.Int("cur", dbCfg.MaxPoolSize))
	}
	if !questDB {
		useLargeReadBuffer(poolCfg.ConnConfig)
		if readOnly {
			// The server refuses every write of a read-only session, whatever statement the process sends.
			if poolCfg.ConnConfig.RuntimeParams == nil {
				poolCfg.ConnConfig.RuntimeParams = map[string]string{}
			}
			poolCfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
		}
	}
	poolCfg.MaxConns = int32(dbCfg.MaxPoolSize)
	connCtx, connCancel := context.WithTimeout(ctx, 5*time.Second)
	defer connCancel()
	dbPool, err_ := pgxpool.NewWithConfig(connCtx, poolCfg)
	if err_ != nil {
		return nil, false, errs.New(core.ErrDbConnFail, err_)
	}
	// Ping to verify connectivity; if QuestDB is not reachable, try to auto-start it.
	pingCtx, pingCancel := context.WithTimeout(ctx, 5*time.Second)
	defer pingCancel()
	if err_ = dbPool.Ping(pingCtx); err_ != nil {
		dbPool.Close()
		if questDB && !readOnly && isLoopbackHost(poolCfg.ConnConfig.Host) {
			// only a QuestDB that already is on this machine is started; nothing is downloaded or installed here
			if ensureErr := startLocalQuestDB(dbCfg, port, dataDir); ensureErr != nil {
				return nil, false, ensureErr
			}
		} else {
			if isDBNotExist(err_) {
				name := poolCfg.ConnConfig.Database
				return nil, false, errs.NewMsg(core.ErrDbConnFail,
					"database %q does not exist on %s:%d; create it once (createdb %s), banbot creates the tables itself: %v",
					name, poolCfg.ConnConfig.Host, port, name, err_)
			}
			return nil, false, errs.New(core.ErrDbConnFail, err_) // a read-only or remote open never starts a server
		}
		// Retry after QuestDB is started.
		retryCtx, retryCancel := context.WithTimeout(ctx, 10*time.Second)
		defer retryCancel()
		dbPool, err_ = pgxpool.NewWithConfig(retryCtx, poolCfg)
		if err_ != nil {
			return nil, false, errs.New(core.ErrDbConnFail, err_)
		}
	}

	// When auto-detect is still ambiguous (non-5432, non-8812), probe QuestDB-specific syntax.
	if !backendKnown {
		var n int64
		probeCtx, probeCancel := context.WithTimeout(ctx, 3*time.Second)
		defer probeCancel()
		if probeErr := dbPool.QueryRow(probeCtx, `select count() from tables()`).Scan(&n); probeErr != nil {
			// QuestDB probe failed – treat as TimescaleDB/PostgreSQL.
			questDB = false
		}
	}

	return dbPool, questDB, nil
}

// databaseBackendForConfig returns the backend selected without connecting.
// The result is marked unknown for non-standard ports because those require
// the same QuestDB probe used by the actual pool setup.
func databaseBackendForConfig(dbCfg *config.DatabaseConfig) (bool, bool, error) {
	if dbCfg == nil {
		return false, false, fmt.Errorf("database config is missing")
	}
	poolCfg, err := pgxpool.ParseConfig(NormalizeDatabaseURL(dbCfg.Url))
	if err != nil {
		return false, false, err
	}
	return databaseBackendForPoolConfig(dbCfg, poolCfg)
}

func databaseBackendForPoolConfig(dbCfg *config.DatabaseConfig, poolCfg *pgxpool.Config) (bool, bool, error) {
	if dbCfg == nil || poolCfg == nil || poolCfg.ConnConfig == nil {
		return false, false, fmt.Errorf("database connection config is missing")
	}
	dbType := strings.ToLower(strings.TrimSpace(dbCfg.DbType))
	port := poolCfg.ConnConfig.Port
	switch dbType {
	case "questdb", "quest":
		return true, true, nil
	case "timescale", "timescaledb", "postgres", "postgresql", "postgresql+timescale":
		return false, true, nil
	case "":
		// Auto-detect by port: 8812 = QuestDB default, 5432 = PostgreSQL default.
		if port == 8812 {
			return true, true, nil
		}
		if port == 5432 {
			return false, true, nil
		}
		// Keep the historical optimistic QuestDB choice until the probe runs.
		return true, false, nil
	default:
		return false, false, fmt.Errorf("unsupported database type %q", dbCfg.DbType)
	}
}

// normalizeDatabaseURL accepts legacy configs that bracket an IPv4 host. URL
// brackets are valid for IPv6 only, but older worker configs used them around
// 127.0.0.1; normalize that form before pgx parses the connection string.
func NormalizeDatabaseURL(raw string) string {
	return strings.ReplaceAll(raw, "@[127.0.0.1]", "@127.0.0.1")
}

type Tx struct {
	tx     pgx.Tx
	closed bool
}

func (t *Tx) Close(ctx context.Context, commit bool) *errs.Error {
	if t.closed {
		return nil
	}
	var err error
	if commit {
		err = t.tx.Commit(ctx)
	} else {
		err = t.tx.Rollback(ctx)
	}
	t.closed = true
	if err != nil {
		return NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

func (q *Queries) SetShow(allow bool) {
	if it, ok := q.DB.(*SubQueries); ok {
		it.ShowLog = allow
	}
}

func (q *Queries) NewTx(ctx context.Context) (*Tx, *Queries, *errs.Error) {
	var tx pgx.Tx
	var err error
	if q.Store.pool == nil {
		err = fmt.Errorf("storage pool is not configured")
	} else if q.Store.ReadOnly() {
		tx, err = q.Store.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	} else {
		tx, err = q.Store.pool.Begin(ctx)
	}
	if err != nil {
		return nil, nil, errs.New(core.ErrDbConnFail, err)
	}
	allowShow := false
	if q != nil {
		if it, ok := q.DB.(*SubQueries); ok {
			allowShow = it.ShowLog
		}
	}
	nq := q.WithTx(&SubQueries{Db: tx, ShowLog: allowShow, Storage: q.Store})
	return &Tx{tx: tx}, nq, nil
}

func (q *Queries) Exec(ctx context.Context, sql string, args ...interface{}) *errs.Error {
	_, err_ := q.DB.Exec(ctx, sql, args...)
	if err_ != nil {
		return NewDbErr(core.ErrDbExecFail, err_)
	}
	return nil
}

type SubQueries struct {
	Db      DBTX
	ShowLog bool
	Storage *Storage
}

func (q *SubQueries) Begin(ctx context.Context) (pgx.Tx, error) {
	if tx, ok := q.Db.(pgx.Tx); ok {
		return tx.Begin(ctx)
	}
	if beginner, ok := q.Db.(DbBeginner); ok {
		return beginner.Begin(ctx)
	}
	return nil, fmt.Errorf("db is not pgx.Tx")
}

func (q *SubQueries) Commit(ctx context.Context) error {
	if tx, ok := q.Db.(pgx.Tx); ok {
		return tx.Commit(ctx)
	}
	return fmt.Errorf("db is not pgx.Tx")
}

func (q *SubQueries) Rollback(ctx context.Context) error {
	if tx, ok := q.Db.(pgx.Tx); ok {
		return tx.Rollback(ctx)
	}
	return fmt.Errorf("db is not pgx.Tx")
}

func (q *SubQueries) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	if err := q.checkBatch(b); err != nil {
		panic(err)
	}
	if tx, ok := q.Db.(pgx.Tx); ok {
		return tx.SendBatch(ctx, b)
	}
	panic("db is not pgx.Tx")
}

func (q *SubQueries) LargeObjects() pgx.LargeObjects {
	if tx, ok := q.Db.(pgx.Tx); ok {
		return tx.LargeObjects()
	}
	panic("db is not pgx.Tx")
}

func (q *SubQueries) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	if tx, ok := q.Db.(pgx.Tx); ok {
		return tx.Prepare(ctx, name, sql)
	}
	return nil, fmt.Errorf("db is not pgx.Tx")
}

func (q *SubQueries) Conn() *pgx.Conn {
	if tx, ok := q.Db.(pgx.Tx); ok {
		return tx.Conn()
	}
	panic("db is not pgx.Tx")
}

func (q *SubQueries) Exec(ctx context.Context, sql string, params ...interface{}) (pgconn.CommandTag, error) {
	if err := q.checkRead("exec", sql); err != nil {
		return pgconn.CommandTag{}, err
	}
	start := time.Now()
	res, err := q.Db.Exec(ctx, sql, params...)
	if q.ShowLog {
		log.Info("db exec", zap.String("sql", sql), zap.Duration("cost", time.Since(start)))
	}
	return res, err
}

func (q *SubQueries) Query(ctx context.Context, sql string, params ...interface{}) (pgx.Rows, error) {
	if err := q.checkRead("query", sql); err != nil {
		return nil, err
	}
	start := time.Now()
	res, err := q.Db.Query(ctx, sql, params...)
	if q.ShowLog {
		log.Info("db query", zap.String("sql", sql), zap.Duration("cost", time.Since(start)))
	}
	return res, err
}

func (q *SubQueries) QueryRow(ctx context.Context, sql string, params ...interface{}) pgx.Row {
	if err := q.checkRead("query", sql); err != nil {
		return rejectedRow{err}
	}
	start := time.Now()
	res := q.Db.QueryRow(ctx, sql, params...)
	if q.ShowLog {
		log.Info("db QueryRow", zap.String("sql", sql), zap.Duration("cost", time.Since(start)))
	}
	return res
}

func (q *SubQueries) CopyFrom(ctx context.Context, tableName pgx.Identifier, columnNames []string, rowSrc pgx.CopyFromSource) (int64, error) {
	if q.Storage.ReadOnly() {
		return 0, orm.ReadOnlyError("copy")
	}
	start := time.Now()
	res, err := q.Db.CopyFrom(ctx, tableName, columnNames, rowSrc)
	if q.ShowLog {
		log.Info("db CopyFrom", zap.String("tbl", tableName.Sanitize()), zap.Duration("cost", time.Since(start)))
	}
	return res, err
}

func isTransientDBConnError(err_ error) bool {
	if err_ == nil {
		return false
	}
	var opErr *net.OpError
	if errors.As(err_, &opErr) {
		return true
	}
	if errors.Is(err_, io.EOF) {
		return true
	}
	msg := strings.ToLower(err_.Error())
	for _, marker := range []string{
		"broken pipe",
		"unexpected eof",
		"connection reset",
		"connection refused",
		"connection closed",
		"use of closed network connection",
	} {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

type qdbPartitionRepair struct {
	Table     string
	Partition string
}

func (r qdbPartitionRepair) SQL() string {
	return fmt.Sprintf("ALTER TABLE %s FORCE DROP PARTITION LIST '%s'", r.Table, r.Partition)
}

func ParseQuestDBMissingPartitionRepair(err error) *qdbPartitionRepair {
	if err == nil {
		return nil
	}
	msg := err.Error()
	match := qdbMissingPartitionErrRe.FindStringSubmatch(msg)
	if len(match) != 3 {
		return nil
	}
	repair := &qdbPartitionRepair{
		Partition: match[1],
		Table:     match[2],
	}
	if !qdbRepairTableNameRe.MatchString(repair.Table) || !qdbRepairPartitionRe.MatchString(repair.Partition) {
		return nil
	}
	stmtMatch := qdbRepairStmtErrRe.FindStringSubmatch(msg)
	if len(stmtMatch) == 3 {
		if stmtMatch[1] != repair.Table || stmtMatch[2] != repair.Partition {
			return nil
		}
	}
	return repair
}

// runQdbMigrations executes the QuestDB schema migrations of the storage as ordered, non-transactional steps
// under its coordination root. Every database, visibility, and migration error is returned to the caller.
func (s *Storage) RunQdbMigrations(ctx context.Context, steps ...RefSchemaStep) *errs.Error {
	if err := s.errIfReadOnly("questdb migrations"); err != nil {
		return NewDbErr(core.ErrDbExecFail, err)
	}
	pool, root := s.pool, s.ProcessLockRoot()
	// Detect QuestDB (PGWire-compatible) vs Postgres/Timescale to avoid executing QuestDB-only DDL on Postgres.
	// QuestDB supports `count()` and `tables()`, while Postgres does not.
	{
		var n int64
		if err := pool.QueryRow(ctx, `select count() from tables()`).Scan(&n); err != nil {
			return NewDbErr(core.ErrDbReadFail, fmt.Errorf("probe questdb tables() before migrations: %w", err))
		}
	}
	// One process at a time: the steps below are not transactional and read their own version markers.
	unlockSetup, lockErr := lockQuestSchemaSetup(ctx, root)
	if lockErr != nil {
		return NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlockSetup()
	unlockCompactTables, lockErr := s.lockAllCompactTablesRead(ctx)
	if lockErr != nil {
		return NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlockCompactTables()

	log.Warn("running database migrations (questdb) ...")
	_, err := pool.Exec(ctx, `
create table if not exists schema_migrations (
  version long,
  applied_ts timestamp
) timestamp(applied_ts) partition by day;
`)
	if err != nil {
		return NewDbErr(core.ErrDbExecFail, err)
	}
	var cur *int64
	if err := pool.QueryRow(ctx, `select max(version) from schema_migrations`).Scan(&cur); err != nil {
		return NewDbErr(core.ErrDbReadFail, err)
	}
	var currentVersion int64
	if cur != nil {
		currentVersion = *cur
	}
	initVersion := currentVersion

	currentVersion, err = s.applyQuestDBMigrations(ctx, pool, DdlQdbMigrations, currentVersion)
	if err != nil {
		return NewDbErr(core.ErrDbExecFail, err)
	}
	if initVersion < currentVersion {
		// The markers are WAL rows: the next process must be able to read them before it may start.
		if err := s.waitQuestSchemaVersionVisible(ctx, pool, currentVersion); err != nil {
			return NewDbErr(core.ErrDbReadFail, err)
		}
		log.Info("database migration completed", zap.Int64("from", initVersion), zap.Int64("to", currentVersion))
	}
	if err := EnsureQuestDBCreateTables(ctx, pool, DdlQdbMigrations); err != nil {
		return NewDbErr(core.ErrDbExecFail, err)
	}
	// The bar tables of every family are generated from the family registry, after the migrations (version 8
	// renames the former kline tables into the default family first).
	if err := ensureQuestBarTables(ctx, pool); err != nil {
		return NewDbErr(core.ErrDbExecFail, err)
	}
	// Reference tables (fundamentals, membership, ...) are ensured by their owners' registered steps.
	if err := ensureQuestRefTables(ctx, pool, steps); err != nil {
		return NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

func EnsureQuestDBCreateTables(ctx context.Context, db QuestExecer, ddl string) error {
	for _, stmt := range SplitQuestDBStatements(ddl) {
		trimmed := strings.TrimSpace(stmt)
		lower := strings.ToLower(trimmed)
		if !strings.HasPrefix(lower, "create table if not exists ") {
			continue
		}
		if _, err := db.Exec(ctx, trimmed); err != nil {
			return err
		}
	}
	return nil
}

func SplitQuestDBStatements(ddl string) []string {
	parts := strings.Split(ddl, ";")
	stmts := make([]string, 0, len(parts))
	for _, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" {
			continue
		}
		lines := strings.Split(trimmed, "\n")
		kept := make([]string, 0, len(lines))
		for _, line := range lines {
			line = strings.TrimSpace(line)
			if line == "" || strings.HasPrefix(line, "--") {
				continue
			}
			kept = append(kept, line)
		}
		if len(kept) == 0 {
			continue
		}
		stmts = append(stmts, strings.Join(kept, "\n"))
	}
	return stmts
}

// runPgMigrations executes TimescaleDB/PostgreSQL schema migrations using schema_migrations table. Processes
// that start at the same time on one database run it one after another (withPgSchemaLock); on an up-to-date
// database it only reads.
func runPgMigrations(ctx context.Context, pool *pgxpool.Pool, steps ...RefSchemaStep) *errs.Error {
	return runPgMigrationsObserved(ctx, pool, nil, steps)
}

// runPgMigrationsObserved is runPgMigrations reporting every migration unit it applied (observe may be nil).
func runPgMigrationsObserved(ctx context.Context, pool *pgxpool.Pool, observe func(migrationUnit), steps []RefSchemaStep) *errs.Error {
	var res *errs.Error
	if err := withPgSchemaLock(ctx, pool, func() error {
		res = runPgMigrationsLocked(ctx, pool, steps, observe)
		return nil
	}); err != nil {
		return NewDbErr(core.ErrDbExecFail, err)
	}
	return res
}

// exSymbolCheckVersion is the migration after which the rows the exsymbol carry-over left out or changed are reported.
const exSymbolCheckVersion = 16

// orphanExSymbols lists the former exsymbol rows with recorded series whose sid now belongs to nothing or to
// another instrument: no instrument row (their (scope, symbol) was taken by another row), or one of another symbol
// or market type than the catalog the series were stored under.
func orphanExSymbols(ctx context.Context, pool *pgxpool.Pool) ([]string, error) {
	rows, err := pool.Query(ctx, `SELECT e.id, e.market, e.symbol, coalesce(i.symbol, ''),
  CASE WHEN i.sid IS NULL THEN '' WHEN i.kind = 'option' THEN 'option'
       WHEN i.kind = 'spot' THEN 'spot' WHEN i.inverse THEN 'inverse' ELSE 'linear' END
FROM public.exsymbol e LEFT JOIN public.instrument i ON i.sid = e.id
WHERE EXISTS (SELECT 1 FROM public.sranges s WHERE s.sid = e.id)
  AND (i.sid IS NULL OR i.symbol <> e.symbol
    OR (CASE WHEN e.market IN ('option', 'linear', 'inverse') THEN e.market ELSE 'spot' END) <>
       (CASE WHEN i.kind = 'option' THEN 'option' WHEN i.kind = 'spot' THEN 'spot'
             WHEN i.inverse THEN 'inverse' ELSE 'linear' END))
ORDER BY e.id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var sid int32
		var market, symbol, nowSymbol, nowMarket string
		if err := rows.Scan(&sid, &market, &symbol, &nowSymbol, &nowMarket); err != nil {
			return nil, err
		}
		line := fmt.Sprintf("%d %s %s", sid, market, symbol)
		if nowSymbol != "" {
			line += fmt.Sprintf(" -> now %s %s", nowMarket, nowSymbol)
		}
		out = append(out, line)
	}
	return out, rows.Err()
}

// warnOrphanExSymbols only reports: whose history it is can only be told from the stored prices.
func warnOrphanExSymbols(ctx context.Context, pool *pgxpool.Pool) {
	orphans, err := orphanExSymbols(ctx, pool)
	if err != nil {
		log.Warn("check for series without an instrument failed", zap.Error(err))
		return
	}
	if len(orphans) > 0 {
		log.Warn("stored series whose sid has no instrument or another one than in the former exsymbol catalog",
			zap.Int("num", len(orphans)), zap.Strings("rows", orphans))
	}
}

// runPgMigrationsLocked is the schema setup itself; the caller holds the schema lock.
func runPgMigrationsLocked(ctx context.Context, pool *pgxpool.Pool, steps []RefSchemaStep, observe func(migrationUnit)) *errs.Error {
	log.Info("running database migrations (timescaledb) ...")
	if err := ensurePgBaseSchema(ctx, pool); err != nil {
		return err
	}
	// Ensure schema_migrations table exists.
	if _, err2 := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
  version     bigint PRIMARY KEY,
  applied_at  timestamptz NOT NULL DEFAULT now()
)`); err2 != nil {
		return NewDbErr(core.ErrDbExecFail, err2)
	}

	var cur *int64
	if err2 := pool.QueryRow(ctx, `SELECT max(version) FROM schema_migrations`).Scan(&cur); err2 != nil {
		return NewDbErr(core.ErrDbReadFail, err2)
	}
	var currentVersion int64
	if cur != nil {
		currentVersion = *cur
	}
	initVersion := currentVersion

	for _, migration := range pgMigrationVersions(DdlPgMigrations) {
		if migration.err != nil {
			return NewDbErr(core.ErrDbExecFail, migration.err)
		}
		if migration.Version <= currentVersion {
			continue
		}
		if err := applyPgMigration(ctx, pool, migration, observe); err != nil {
			return err
		}
		currentVersion = migration.Version
	}
	if initVersion < currentVersion {
		log.Info("pg migration completed", zap.Int64("from", initVersion), zap.Int64("to", currentVersion))
	}
	if initVersion < exSymbolCheckVersion && currentVersion >= exSymbolCheckVersion {
		warnOrphanExSymbols(ctx, pool)
	}
	// The bar tables of every family are generated from the family registry and ensured at every setup, after
	// the migrations (version 13 renames the former kline tables into the default family first).
	if err2 := ensurePgBarTables(ctx, pool); err2 != nil {
		return NewDbErr(core.ErrDbExecFail, err2)
	}
	if err2 := ensurePgRefTables(ctx, pool, steps); err2 != nil {
		return NewDbErr(core.ErrDbExecFail, err2)
	}
	if err2 := ensureTimescaleCompression(ctx, pool); err2 != nil {
		return NewDbErr(core.ErrDbExecFail, err2)
	}
	return nil
}

// ensurePgBaseSchema creates the base schema on a database that does not have it yet (no sranges table).
func ensurePgBaseSchema(ctx context.Context, pool *pgxpool.Pool) *errs.Error {
	// Check if sranges table already exists (base schema was applied).
	var tblCount int
	err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM pg_class WHERE relname = 'sranges'`).Scan(&tblCount)
	if err != nil {
		return NewDbErr(core.ErrDbReadFail, err)
	}
	if tblCount != 0 {
		return nil
	}
	// Some pre-migration installations have the legacy calendars.name
	// column but no sranges table. The current base schema creates indexes
	// on calendars.market, so reconcile that one prerequisite before the
	// base DDL rather than attempting the later migration after it fails.
	if _, err2 := pool.Exec(ctx, legacyPgCalendarRenameSQL); err2 != nil {
		return NewDbErr(core.ErrDbExecFail, err2)
	}
	log.Info("initializing timescaledb base schema...")
	// TimescaleDB is optional: without it the bar tables are plain PostgreSQL tables.
	if err2 := ensurePgTimescaleExtension(ctx, pool); err2 != nil {
		return NewDbErr(core.ErrDbExecFail, err2)
	}
	if err2 := execMultiSQL(ctx, pool, DdlPgSchema); err2 != nil {
		return NewDbErr(core.ErrDbExecFail, err2)
	}
	return nil
}

// pgMigration is one "-- version N" section of the PostgreSQL migration script. A section whose marker cannot
// be parsed carries err, which the runner reports when it reaches the section.
type pgMigration struct {
	version int64
	sql     string
	err     error
}

// parsePgMigrations splits the migration script into its versioned sections in script order. Sections without
// a body and comment-only or template markers are skipped. It is pure.
func parsePgMigrations(ddl string) []pgMigration {
	var out []pgMigration
	for _, migration := range strings.Split(ddl, "-- version") {
		migration = strings.TrimSpace(migration)
		if migration == "" {
			continue
		}
		lines := strings.SplitN(migration, "\n", 2)
		if len(lines) < 2 {
			continue
		}
		versionStr := strings.TrimSpace(lines[0])
		version, err := strconv.ParseInt(versionStr, 10, 64)
		if err != nil {
			if strings.HasPrefix(versionStr, "--") || strings.Contains(versionStr, "<") {
				continue
			}
			// A section whose marker is not a number would be dropped while the version before it is
			// still recorded as applied, leaving its tables missing for good.
			out = append(out, pgMigration{err: fmt.Errorf("invalid pg migration version marker %q", versionStr)})
			continue
		}
		out = append(out, pgMigration{version: version, sql: lines[1]})
	}
	return out
}

// applyPgMigration runs the units of one migration (its statements, then its hook) and its schema_migrations row
// in a single transaction. observe, when set, sees every unit after it succeeded (the transaction may still roll
// back at a later unit).
func applyPgMigration(ctx context.Context, pool *pgxpool.Pool, m migrationVersion, observe func(migrationUnit)) *errs.Error {
	tx, err2 := pool.Begin(ctx)
	if err2 != nil {
		return NewDbErr(core.ErrDbExecFail, err2)
	}
	for _, unit := range m.Units {
		if err2 = unit.applyPg(ctx, tx); err2 != nil {
			_ = tx.Rollback(ctx)
			return NewDbErr(core.ErrDbExecFail, err2)
		}
		if observe != nil {
			observe(unit)
		}
	}
	if _, err2 = tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1) ON CONFLICT DO NOTHING`, m.Version); err2 != nil {
		_ = tx.Rollback(ctx)
		return NewDbErr(core.ErrDbExecFail, err2)
	}
	if err2 = tx.Commit(ctx); err2 != nil {
		return NewDbErr(core.ErrDbExecFail, err2)
	}
	return nil
}

// boolLit returns the SQL literal for a Go bool.
func BoolLit(v bool) string {
	if v {
		return "true"
	}
	return "false"
}

// pgReadBufferSize is the socket read-ahead of PostgreSQL connections. The
// default 4 KiB chunk reader issues one read syscall per ~30 K-line rows, which
// dominates large range scans; a larger buffer lets one syscall serve many rows.
const pgReadBufferSize = 256 << 10

func useLargeReadBuffer(cfg *pgx.ConnConfig) {
	if cfg == nil {
		return
	}
	cfg.BuildFrontend = func(r io.Reader, w io.Writer) *pgproto3.Frontend {
		return pgproto3.NewFrontend(bufio.NewReaderSize(r, pgReadBufferSize), w)
	}
}
