package orm

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/lock"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

// Storage owns one database pool, the immutable backend/coordination identity of that pool and every piece of
// process-level coordination state that belongs to it: table leases, compaction state, writer and sync locks,
// the schema-ready marker. Two Storages never share state; runtime-owned ORM objects receive the Storage they
// were built for. The zero value is usable by unit tests that only need a backend flag.
type Storage struct {
	pool     *pgxpool.Pool
	questDB  bool
	identity string
	testDB   DBTX // unit tests only: Conn hands out this double instead of a pooled connection
	opts     StorageOptions

	closeFn   func()
	closeOnce sync.Once

	locksOnce sync.Once
	locks     *qdbx.TableLocks

	backendOnce sync.Once
	backend     Backend

	sranges      srangesCache // segment cache of the K-line holes (see srange.go)
	insLocks     insKlineLocks
	heldInserts  heldInsertLocks
	ilp          ilpState
	placeholders sync.Map // [2]int{cols, rows} -> "($1,..),($n,..)" (see placeholderRows)

	cpt     compactState
	workers compactWorker

	adjustWriters  lock.KeyedMutex[adjustWriterKey]
	versionedWrite lock.KeyedMutex[versionedLockKey]
	membershipSync lock.KeyedMutex[string]
	finSeen        lock.LastSeen[int32]
	adjSeen        lock.LastSeen[int32]
	rollSeen       lock.LastSeen[int32]

	schemaMu    sync.Mutex
	schemaReady bool
}

// adjustWriterKey identifies the writers of one instrument's adjustment data in one table.
type adjustWriterKey struct {
	table string
	sid   int32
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
	WarnBarEnrich       func(msg string, fields ...zap.Field)
	CatalogSymbolLookup func(state *Catalog, exchangeName, symbol string) (*Instrument, error)
	KlineRangeLookup    func(state *Catalog, sid int32, timeFrame string) (int64, int64, error)
	RollHasBar          func(ctx context.Context, q *Queries, ins *Instrument, dayMS int64) (bool, *errs.Error)
	RollReadBars        func(ctx context.Context, q *Queries, ins *Instrument, endMS int64) ([]RollBar, *errs.Error)
	RunPgMigrations     func(ctx context.Context, pool *pgxpool.Pool) *errs.Error
	RunQdbMigrations    func(ctx context.Context, s *Storage) *errs.Error
	// SyncRecoveryFile and SyncRecoveryDir replace the fsync of SID/exsymbol recovery marker files and of their
	// directories.
	SyncRecoveryFile func(*os.File) error
	SyncRecoveryDir  func(path string) error
	// AdjDailyBars reads the stored raw 1d bars of ins that start before endMS, ascending; AdjKnownDailyRanges
	// returns the parts of [startMS, endMS) whose 1d bars are known. They replace the derivation reads in tests
	// without bar tables.
	AdjDailyBars        func(ctx context.Context, q *Queries, ins *Instrument, endMS int64) ([]*banexg.Kline, *errs.Error)
	AdjKnownDailyRanges func(ctx context.Context, q *Queries, ins *Instrument, startMS, endMS int64) ([]MSRange, *errs.Error)
	// Intents replaces the file-backed store of QuestDB table swap intents.
	Intents qdbx.IntentStore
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
	Hooks              StorageHooks
}

// StorageOption customizes a Storage at construction.
type StorageOption func(*StorageOptions)

// WithStorageOptions applies fn to the options of the Storage being built.
func WithStorageOptions(fn func(*StorageOptions)) StorageOption { return fn }

func newStorage(pool *pgxpool.Pool, questDB bool, identity string, opts []StorageOption) *Storage {
	s := &Storage{pool: pool, questDB: questDB, identity: strings.TrimSpace(identity)}
	for _, opt := range opts {
		if opt != nil {
			opt(&s.opts)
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
	dbPool, questDB, err := pgConnPoolForConfig(ctx, dbCfg)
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
// OpenStorage leaves to callers; a Storage migrates at most once.
func (s *Storage) EnsureSchema(ctx context.Context, dbCfg *config.DatabaseConfig) *errs.Error {
	if s == nil {
		return errs.NewMsg(core.ErrDbConnFail, "storage is not configured")
	}
	if dbCfg == nil || !dbCfg.AutoCreate {
		return nil
	}
	s.schemaMu.Lock()
	defer s.schemaMu.Unlock()
	if s.schemaReady {
		return nil
	}
	var err *errs.Error
	if s.questDB {
		if run := s.opts.Hooks.RunQdbMigrations; run != nil {
			err = run(ctx, s)
		} else {
			err = s.runQdbMigrations(ctx)
		}
	} else {
		run := s.opts.Hooks.RunPgMigrations
		if run == nil {
			run = runPgMigrations
		}
		err = run(ctx, s.pool)
	}
	if err != nil {
		return err
	}
	s.schemaReady = true
	return nil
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
	return s != nil && s.questDB
}

func (s *Storage) Identity() string {
	if s == nil {
		return ""
	}
	return s.identity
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
	return CompactProcessLockRootForIdentity(s.identity)
}

// tableLocks are the cross-process leases and in-process read/write locks of this storage's QuestDB tables.
func (s *Storage) tableLocks() *qdbx.TableLocks {
	s.locksOnce.Do(func() { s.locks = qdbx.NewTableLocks(s.ProcessLockRoot()) })
	return s.locks
}

// visibility is the write-then-read waiting of this storage (see qdbx.Visibility).
func (s *Storage) visibility() *qdbx.Visibility {
	return &s.opts.Visibility
}

// waitRead, waitSeries, waitGrace and waitVerify poll check inside the matching qdbx.Visibility window.
func (s *Storage) waitRead(ctx context.Context, check func() (bool, error)) (bool, error) {
	v := s.visibility()
	return v.Wait(ctx, v.Read(), check)
}

func (s *Storage) waitSeries(ctx context.Context, check func() (bool, error)) (bool, error) {
	v := s.visibility()
	return v.Wait(ctx, v.Series(), check)
}

func (s *Storage) waitGrace(ctx context.Context, check func() (bool, error)) (bool, error) {
	v := s.visibility()
	return v.Wait(ctx, v.Grace(), check)
}

func (s *Storage) waitVerify(ctx context.Context, check func() (bool, error)) (bool, error) {
	v := s.visibility()
	return v.Wait(ctx, v.Verify(), check)
}

// swapper replaces QuestDB tables with intent recovery under this storage's coordination root.
func (s *Storage) swapper() *qdbx.Swapper {
	intents := s.opts.Hooks.Intents
	if intents == nil {
		intents = &qdbx.FileIntentStore{Root: s.ProcessLockRoot()}
	}
	return &qdbx.Swapper{Intents: intents, Vis: s.visibility()}
}

// Conn acquires a connection owned by this Storage and binds the resulting
// Queries to the same backend and coordination identity.
func (s *Storage) Conn(ctx context.Context) (*Queries, *pgxpool.Conn, *errs.Error) {
	if s != nil && s.testDB != nil {
		return NewWithStorage(s.testDB, s), &pgxpool.Conn{}, nil
	}
	if s == nil || s.pool == nil {
		return nil, nil, errs.NewMsg(core.ErrDbConnFail, "storage pool is not configured")
	}
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, nil, errs.New(core.ErrDbConnFail, err)
	}
	return NewWithStorage(&SubQueries{db: conn, storage: s}, s), conn, nil
}

// NewQueries binds an existing DBTX to this Storage. It is primarily useful
// for test doubles and transaction wrappers; normal callers should use Conn.
func (s *Storage) NewQueries(db DBTX) *Queries {
	return NewWithStorage(db, s)
}

func (q *Queries) tableReadLock(ctx context.Context, table string) (func(), error) {
	return q.storage.lockTableRead(ctx, table)
}

func (q *Queries) tableWriteLock(table string) (func(), bool, error) {
	return q.storage.tryLockTableWrite(table)
}

// Conn acquires a connection from the storage the catalog is bound to.
func (s *Catalog) Conn(ctx context.Context) (*Queries, *pgxpool.Conn, *errs.Error) {
	storage := s.Storage()
	if storage == nil {
		return nil, nil, errs.NewMsg(core.ErrDbConnFail, "instrument catalog is not bound to storage")
	}
	q, conn, err := storage.Conn(ctx)
	if q != nil {
		q = q.WithSeriesCatalog(s)
	}
	return q, conn, err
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
	if s.identity == "" {
		return fmt.Sprintf("storage(questdb=%t)", s.questDB)
	}
	return fmt.Sprintf("storage(%s, questdb=%t)", s.identity, s.questDB)
}

// hooks are the test seams of the storage; a nil storage has none.
func (s *Storage) hooks() *StorageHooks {
	if s == nil {
		return &StorageHooks{}
	}
	return &s.opts.Hooks
}

// Tunables with their defaults.

func (s *Storage) adjConflictTolerance() float64 {
	if s != nil && s.opts.Adjust.ConflictTolerance > 0 {
		return s.opts.Adjust.ConflictTolerance
	}
	return 1e-6
}

func (s *Storage) adjCheckTolerance() float64 {
	if s != nil && s.opts.Adjust.CheckTolerance > 0 {
		return s.opts.Adjust.CheckTolerance
	}
	return 1e-3
}

func (s *Storage) factorLineTTL() time.Duration {
	if s != nil && s.opts.Adjust.FactorLineTTL > 0 {
		return s.opts.Adjust.FactorLineTTL
	}
	return time.Minute
}

func (s *Storage) barEnrichRetryPage() int {
	if s != nil && s.opts.BarEnrichRetryPage > 0 {
		return s.opts.BarEnrichRetryPage
	}
	return 20000
}

func (s *Storage) compactWorkerTick() time.Duration {
	if s != nil && s.opts.CompactWorkerTick > 0 {
		return s.opts.CompactWorkerTick
	}
	return 15 * time.Second
}
