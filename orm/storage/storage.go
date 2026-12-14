package storage

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/lock"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Storage owns one database pool, the immutable backend/coordination identity of that pool and every piece of
// process-level coordination state that belongs to it: table leases, compaction state, writer and sync locks,
// the schema-ready marker. Two Storages never share state; runtime-owned ORM objects receive the Storage they
// were built for. The zero value is usable by unit tests that only need a backend flag.
type Storage struct {
	pool        *pgxpool.Pool
	QuestDB     bool
	IdentityKey string
	TestDB      DBTX // unit tests only: Conn hands out this double instead of a pooled connection
	Opts        StorageOptions

	closeFn   func()
	closeOnce sync.Once

	locksOnce sync.Once
	locks     *qdbx.TableLocks

	backendOnce sync.Once
	backend     Backend

	attached     sync.Map // reflect.Type -> *T, the per-storage state of the domains (see Attached)
	ilp          ilpState
	placeholders sync.Map // [2]int{cols, rows} -> "($1,..),($n,..)" (see placeholderRows)

	cpt     compactState
	workers compactWorker

	versionedWrite lock.KeyedMutex[versionedLockKey]

	schemaMu    sync.Mutex
	schemaReady bool
}

// Attached returns the state of type T that belongs to storage s, created as the zero value on first use. The
// domains keep their caches and lock tables here, so a Storage knows none of their types.
func Attached[T any](s *Storage) *T {
	if s == nil {
		return new(T) // a nil storage has no state to share
	}
	key := reflect.TypeFor[T]()
	if v, ok := s.attached.Load(key); ok {
		return v.(*T)
	}
	v, _ := s.attached.LoadOrStore(key, new(T))
	return v.(*T)
}

// AdjustConfig holds the tolerances and cache lifetime of corporate-action and adjustment-factor handling.
type AdjustConfig struct {
	// ConflictTolerance is the relative difference below which two stored factors count as the same value (1e-6).
	ConflictTolerance float64
	// CheckTolerance is the relative difference tolerated when a fetched factor is checked against the factor
	// derived from corporate actions (1e-3).
	CheckTolerance float64
	// FactorLineTTL bounds how long a factor line read through a catalog stays cached (1m).
	FactorLineTTL time.Duration
}

// StorageHooks are the test seams of a Storage. A nil hook selects the production behaviour.
type StorageHooks struct {
	RunPgMigrations  func(ctx context.Context, pool *pgxpool.Pool) *errs.Error
	RunQdbMigrations func(ctx context.Context, s *Storage) *errs.Error
	// SyncRecoveryFile and SyncRecoveryDir replace the fsync of SID/exsymbol recovery marker files and of their
	// directories.
	SyncRecoveryFile func(*os.File) error
	SyncRecoveryDir  func(path string) error
	// Intents replaces the file-backed store of QuestDB table swap intents.
	Intents qdbx.IntentStore
	// MigrationUnitApplied sees every migration unit (version, 1-based position) after it ran, on both
	// backends. Tests compare it with the plan.
	MigrationUnitApplied func(version int64, seq int)
}

// StorageOptions are the per-storage tunables. Zero fields select the defaults.
type StorageOptions struct {
	Adjust AdjustConfig
	// Visibility sets the write-then-read windows of QuestDB (see qdbx.Visibility).
	Visibility qdbx.Visibility
	// ILP is the QuestDB line protocol endpoint of bulk writes (see ILPOptions).
	ILP ILPOptions
	// CompactWorkerTick is the maintenance period of the compact worker (15s).
	CompactWorkerTick time.Duration
	// BarEnrichRetryPage is the page size of bar-enrichment gap retries (20000).
	BarEnrichRetryPage int
	// ReadOnly makes the Storage refuse every write, schema change and migration (see ReadOnly()).
	ReadOnly bool
	Hooks    StorageHooks
}

// StorageOption customizes a Storage at construction.
type StorageOption func(*StorageOptions)

// WithStorageOptions applies fn to the options of the Storage being built.
func WithStorageOptions(fn func(*StorageOptions)) StorageOption { return fn }

func newStorage(pool *pgxpool.Pool, questDB bool, identity string, opts []StorageOption) *Storage {
	s := &Storage{pool: pool, QuestDB: questDB, IdentityKey: strings.TrimSpace(identity)}
	for _, opt := range opts {
		if opt != nil {
			opt(&s.Opts)
		}
	}
	return s
}

// NewStorage binds an existing pool without taking ownership of its lifetime.
// This is useful when a process owns a shared pool and several runtimes use
// it. Call OpenStorage when Storage should own and close a newly opened pool.
func NewStorage(pool *pgxpool.Pool, questDB bool, identity string, opts ...StorageOption) *Storage {
	return newStorage(pool, questDB, identity, opts)
}

// OpenStorage opens a pool from an immutable database config; it is the only way to obtain a Storage that owns
// its pool. Schema migrations (EnsureSchema) remain an explicit lifecycle step.
func OpenStorage(ctx context.Context, dbCfg *config.DatabaseConfig, dataDir string, opts ...StorageOption) (*Storage, *errs.Error) {
	if dbCfg == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "database config is missing")
	}
	var probe StorageOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&probe)
		}
	}
	dbPool, questDB, err := pgConnPoolForConfig(ctx, dbCfg, dataDir, probe.ReadOnly)
	if err != nil {
		return nil, err
	}
	identity := CanonicalStorageIdentityForType("", dbCfg.Url, dataDir, dbCfg.DbType)
	storage := newStorage(dbPool, questDB, identity, append([]StorageOption{func(o *StorageOptions) { o.ILP = ilpOptionsFor(dbCfg) }}, opts...))
	storage.closeFn = dbPool.Close
	return storage, nil
}

// EnsureSchema initializes or upgrades the banbot schema when the database
// config enables auto_create. It is the explicit lifecycle step that
// OpenStorage leaves to callers; a Storage migrates at most once. steps are the reference tables to ensure
// (nil is an error: see RefSchemaStep). Create-if-missing work and additive migration steps run automatically;
// a pending step that deletes, drops or renames existing rows is refused with orm.ErrMigrationRequired unless
// dbCfg.Migrate is set (see PlanMigrations). With auto_create off nothing is created: a database that holds no
// banbot schema at all is refused with orm.ErrMigrationRequired too (it needs `banbot tool db-migrate --apply`
// or auto_create). A read-only Storage refuses with orm.ErrReadOnly.
func (s *Storage) EnsureSchema(ctx context.Context, dbCfg *config.DatabaseConfig, steps []RefSchemaStep) *errs.Error {
	if s == nil {
		return errs.NewMsg(core.ErrDbConnFail, "storage is not configured")
	}
	if err := s.errIfReadOnly("ensure schema"); err != nil {
		return NewDbErr(core.ErrDbExecFail, err)
	}
	if dbCfg == nil {
		return nil
	}
	if !dbCfg.AutoCreate {
		// nothing is created here, so a database without the banbot schema can only fail later on its first
		// table read; say now that it needs initialising
		return s.requireSchemaPresent(ctx)
	}
	if steps == nil {
		return errs.NewMsg(core.ErrBadConfig, "schema setup needs its reference table steps: pass schemas.RefSteps(), or storage.NoRefSchema() for none")
	}
	s.schemaMu.Lock()
	defer s.schemaMu.Unlock()
	if s.schemaReady {
		return nil
	}
	var err *errs.Error
	if s.QuestDB {
		if run := s.Opts.Hooks.RunQdbMigrations; run != nil {
			err = run(ctx, s)
		} else if err = s.requireMigrateOptIn(ctx, dbCfg.Migrate); err == nil {
			err = s.RunQdbMigrations(ctx, steps...)
		}
	} else {
		if run := s.Opts.Hooks.RunPgMigrations; run != nil {
			err = run(ctx, s.pool)
		} else if err = s.requireMigrateOptIn(ctx, dbCfg.Migrate); err == nil {
			err = runPgMigrationsObserved(ctx, s.pool, s.migrationObserver(), steps)
		}
	}
	if err != nil {
		return err
	}
	s.schemaReady = true
	return nil
}

// migrationObserver adapts the MigrationUnitApplied hook to the PostgreSQL runner (nil without a hook).
func (s *Storage) migrationObserver() func(migrationUnit) {
	hook := s.Opts.Hooks.MigrationUnitApplied
	if hook == nil {
		return nil
	}
	return func(u migrationUnit) { hook(u.Version, u.Seq) }
}

// Pool returns the owned pool for low-level lifecycle operations. Callers must
// not close it unless they own the Storage.
func (s *Storage) Pool() *pgxpool.Pool {
	if s == nil {
		return nil
	}
	return s.pool
}

func (s *Storage) IsQuestDB() bool {
	return s != nil && s.QuestDB
}

func (s *Storage) Identity() string {
	if s == nil {
		return ""
	}
	return s.IdentityKey
}

// ValidateConfig verifies that this storage owner is the concrete backend
// selected by a runtime's immutable database configuration. Runtime-owned
// persistence must not silently use a pool for another database or backend.
func (s *Storage) ValidateConfig(dbCfg *config.DatabaseConfig, dataDir string) error {
	if s == nil {
		return fmt.Errorf("storage is nil")
	}
	if dbCfg == nil || strings.TrimSpace(dbCfg.Url) == "" {
		return nil
	}
	expectedIdentity := CanonicalStorageIdentityForType("", dbCfg.Url, dataDir, dbCfg.DbType)
	if expectedIdentity == "" || s.Identity() != expectedIdentity {
		return fmt.Errorf("storage identity %q does not match database identity %q", s.Identity(), expectedIdentity)
	}
	expectedQuestDB, known, err := databaseBackendForConfig(dbCfg)
	if err != nil {
		return err
	}
	if known && s.IsQuestDB() != expectedQuestDB {
		return fmt.Errorf("storage backend questdb=%t does not match database configuration questdb=%t", s.IsQuestDB(), expectedQuestDB)
	}
	return nil
}

// ProcessLockRoot is the stable process coordination root for this storage.
// It is shared by runtimes that point at the same storage identity and is
// distinct for independent databases.
func (s *Storage) ProcessLockRoot() string {
	if s == nil {
		return ""
	}
	return CompactProcessLockRootForIdentity(s.IdentityKey)
}

// tableLocks are the cross-process leases and in-process read/write locks of this storage's QuestDB tables.
func (s *Storage) TableLocks() *qdbx.TableLocks {
	s.locksOnce.Do(func() { s.locks = qdbx.NewTableLocks(s.ProcessLockRoot()) })
	return s.locks
}

// visibility is the write-then-read waiting of this storage (see qdbx.Visibility).
func (s *Storage) Visibility() *qdbx.Visibility {
	return &s.Opts.Visibility
}

// waitRead, waitSeries, waitGrace and waitVerify poll check inside the matching qdbx.Visibility window.
func (s *Storage) WaitRead(ctx context.Context, check func() (bool, error)) (bool, error) {
	v := s.Visibility()
	return v.Wait(ctx, v.Read(), check)
}

func (s *Storage) WaitSeries(ctx context.Context, check func() (bool, error)) (bool, error) {
	v := s.Visibility()
	return v.Wait(ctx, v.Series(), check)
}

func (s *Storage) WaitGrace(ctx context.Context, check func() (bool, error)) (bool, error) {
	v := s.Visibility()
	return v.Wait(ctx, v.Grace(), check)
}

func (s *Storage) waitVerify(ctx context.Context, check func() (bool, error)) (bool, error) {
	v := s.Visibility()
	return v.Wait(ctx, v.Verify(), check)
}

// swapper replaces QuestDB tables with intent recovery under this storage's coordination root.
func (s *Storage) swapper() *qdbx.Swapper {
	intents := s.Opts.Hooks.Intents
	if intents == nil {
		intents = &qdbx.FileIntentStore{Root: s.ProcessLockRoot()}
	}
	return &qdbx.Swapper{Intents: intents, Vis: s.Visibility()}
}

// Conn acquires a connection owned by this Storage and binds the resulting
// Queries to the same backend and coordination identity.
func (s *Storage) Conn(ctx context.Context) (*Queries, *pgxpool.Conn, *errs.Error) {
	if s != nil && s.TestDB != nil {
		return NewWithStorage(s.TestDB, s), &pgxpool.Conn{}, nil
	}
	if s == nil || s.pool == nil {
		return nil, nil, errs.NewMsg(core.ErrDbConnFail, "storage pool is not configured")
	}
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, nil, errs.New(core.ErrDbConnFail, err)
	}
	return NewWithStorage(&SubQueries{Db: conn, Storage: s}, s), conn, nil
}

// NewQueries binds an existing DBTX to this Storage. It is primarily useful
// for test doubles and transaction wrappers; normal callers should use Conn.
func (s *Storage) NewQueries(db DBTX) *Queries {
	return NewWithStorage(db, s)
}

func (q *Queries) TableReadLock(ctx context.Context, table string) (func(), error) {
	return q.Store.LockTableRead(ctx, table)
}

func (q *Queries) TableWriteLock(table string) (func(), bool, error) {
	return q.Store.TryLockTableWrite(table)
}

// Close releases a pool opened by OpenStorage and stops the compact worker. Shared pools created through
// NewStorage are intentionally not closed here.
func (s *Storage) Close() {
	if s == nil {
		return
	}
	s.closeOnce.Do(func() {
		s.StopCompactWorker()
		if s.closeFn != nil {
			s.closeFn()
		}
	})
}

func (s *Storage) String() string {
	if s == nil {
		return "<nil>"
	}
	if s.IdentityKey == "" {
		return fmt.Sprintf("storage(questdb=%t)", s.QuestDB)
	}
	return fmt.Sprintf("storage(%s, questdb=%t)", s.IdentityKey, s.QuestDB)
}

// hooks are the test seams of the storage; a nil storage has none.
func (s *Storage) hooks() *StorageHooks {
	if s == nil {
		return &StorageHooks{}
	}
	return &s.Opts.Hooks
}

func (s *Storage) AdjConflictTolerance() float64 {
	if s != nil && s.Opts.Adjust.ConflictTolerance > 0 {
		return s.Opts.Adjust.ConflictTolerance
	}
	return 1e-6
}

func (s *Storage) AdjCheckTolerance() float64 {
	if s != nil && s.Opts.Adjust.CheckTolerance > 0 {
		return s.Opts.Adjust.CheckTolerance
	}
	return 1e-3
}

func (s *Storage) FactorLineTTL() time.Duration {
	if s != nil && s.Opts.Adjust.FactorLineTTL > 0 {
		return s.Opts.Adjust.FactorLineTTL
	}
	return time.Minute
}

func (s *Storage) BarEnrichRetryPage() int {
	if s != nil && s.Opts.BarEnrichRetryPage > 0 {
		return s.Opts.BarEnrichRetryPage
	}
	return 20000
}

func (s *Storage) compactWorkerTick() time.Duration {
	if s != nil && s.Opts.CompactWorkerTick > 0 {
		return s.Opts.CompactWorkerTick
	}
	return 15 * time.Second
}
