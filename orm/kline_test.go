package orm

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/qdbx"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

type klineSyncTestDB struct {
	queries int
}

func (db *klineSyncTestDB) Exec(context.Context, string, ...interface{}) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

func (db *klineSyncTestDB) Query(context.Context, string, ...interface{}) (pgx.Rows, error) {
	db.queries++
	return nil, errors.New("query rejected")
}

func (*klineSyncTestDB) QueryRow(context.Context, string, ...interface{}) pgx.Row { return nil }

func (*klineSyncTestDB) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, nil
}

type klineSyncFactoryExchange struct {
	banexg.BanExchange
}

func TestSyncKlineTFsWithDepsDeclinedDoesNotQuery(t *testing.T) {
	called := false
	err := SyncKlineTFsWithDeps(&config.CmdArgs{}, KlineSyncDeps{
		Context: context.Background(),
		ConfirmAll: func(context.Context) (bool, error) {
			called = true
			return false, nil
		},
	}, nil)
	if err != nil {
		t.Fatalf("declined sync error = %v", err)
	}
	if !called {
		t.Fatal("all-symbol confirmation was not requested")
	}
}

func TestSyncKlineTFsWithDepsUnknownPairsDoesNotQueryOrExpandToAll(t *testing.T) {
	db := &klineSyncTestDB{}
	factoryCalled := false
	err := SyncKlineTFsWithDeps(&config.CmdArgs{Pairs: []string{"MISSING/USDT"}}, KlineSyncDeps{
		Context: context.Background(),
		Queries: testQueries(t, db, false),
		Symbols: []*Instrument{{ID: 1, Scope: "first", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}},
		ExchangeFactory: func(context.Context, string, string) (banexg.BanExchange, *errs.Error) {
			factoryCalled = true
			return &klineSyncFactoryExchange{}, nil
		},
	}, nil)
	if err != nil {
		t.Fatalf("unknown pair sync error = %v", err)
	}
	if factoryCalled || db.queries != 0 {
		t.Fatalf("unknown pair sync accessed factory=%t queries=%d", factoryCalled, db.queries)
	}
}

func TestSyncKlineTFsWithDepsEnumeratesEveryStoredIdentity(t *testing.T) {
	db := &klineSyncTestDB{}
	var calls []string
	err := SyncKlineTFsWithDeps(&config.CmdArgs{Force: true}, KlineSyncDeps{
		Context: context.Background(),
		Queries: testQueries(t, db, false),
		Symbols: []*Instrument{
			{ID: 1, Scope: "first", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
			{ID: 2, Scope: "second", Kind: KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"},
			{ID: 3, Scope: "first", Kind: KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"},
		},
		ExchangeFactory: func(_ context.Context, exchange, market string) (banexg.BanExchange, *errs.Error) {
			calls = append(calls, exchange+":"+market)
			return &klineSyncFactoryExchange{}, nil
		},
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "query rejected") {
		t.Fatalf("sync error = %v, want rejected query after factory enumeration", err)
	}
	if !reflect.DeepEqual(calls, []string{"first:spot", "second:linear"}) {
		t.Fatalf("factory identities = %v, want all stored exchange markets", calls)
	}
	if db.queries != 1 {
		t.Fatalf("database queries = %d, want one FixKInfoZeros query", db.queries)
	}
}

// integrationSymbols is the symbol catalog shared by this package's gated integration tests; useIntegrationStorage
// rebinds it to the storage a test opened.
var integrationSymbols = NewCatalog()

// integrationStorage and integrationCfg are the database and configuration the gated integration tests of this
// package run against (set by initApp or useIntegrationStorage).
var (
	integrationStorage *Storage
	integrationCfg     *config.Config
)

// integrationConfig is the configuration of the running integration test; an empty one outside initApp.
func integrationConfig() *config.Config {
	if integrationCfg != nil {
		return integrationCfg
	}
	return &config.Config{}
}

// useIntegrationStorage makes storage the database of the integration helpers for the rest of the test.
func useIntegrationStorage(t testing.TB, storage *Storage, cfg *config.Config, dataDir string) {
	t.Helper()
	prevStorage, prevCfg, prevSymbols := integrationStorage, integrationCfg, integrationSymbols
	integrationStorage, integrationCfg = storage, cfg
	integrationSymbols = NewCatalogWithStorage(storage, nil, "")
	t.Cleanup(func() {
		integrationStorage, integrationCfg, integrationSymbols = prevStorage, prevCfg, prevSymbols
	})
	if dataDir != "" {
		if err := BindExSymbolRecoveryDir(integrationSymbols, dataDir); err != nil {
			t.Fatalf("bind exsymbol recovery dir: %v", err)
		}
	}
}

// openIntegrationPg opens the TimescaleDB the integration switch names (skips without one) as the integration
// storage.
func openIntegrationPg(t *testing.T) *Storage {
	t.Helper()
	storage, dataDir := realDBOpen(t, realDBPgEnv, "timescale")
	useIntegrationStorage(t, storage, &config.Config{}, dataDir)
	return storage
}

// openIntegrationQdb opens the QuestDB the integration switch names (skips without one) as the integration storage.
func openIntegrationQdb(t *testing.T) *Storage {
	t.Helper()
	storage, dataDir := realDBOpen(t, realDBQuestEnv, "questdb")
	useIntegrationStorage(t, storage, &config.Config{}, dataDir)
	return storage
}

// integrationConn acquires a connection of the integration storage with the runtime options of the integration
// configuration, the integration catalog and exchange bound.
func integrationConn(ctx context.Context) (*Queries, *pgxpool.Conn, *errs.Error) {
	q, conn, err := integrationStorage.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	options := NewKlineRuntimeOptions(&core.State{}, integrationConfig(), time.Now().UnixMilli(), integrationStorage)
	q = q.WithKlineRuntimeOptions(options).WithSeriesCatalog(integrationSymbols)
	if testExchange != nil {
		q = q.WithExchange(testExchange)
	}
	return q, conn, nil
}

// integrationMarketLoad is the MarketLoad of the integration configuration.
func integrationMarketLoad() MarketLoad {
	return MarketLoad{Config: integrationConfig(), DataDir: config.GetDataDirSafe(), Core: &core.State{}}
}

// loadIntegrationSymbols reads every stored exchange's symbols into
// integrationSymbols.
func loadIntegrationSymbols() *errs.Error {
	ctx := context.Background()
	sess, conn, err := integrationConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	exchanges, err_ := sess.ListScopes(ctx)
	if err_ != nil {
		return NewDbErr(core.ErrDbReadFail, err_)
	}
	for _, exgID := range exchanges {
		if err = sess.WithCatalog(integrationSymbols).LoadVenue(exgID); err != nil {
			return err
		}
	}
	return nil
}

// initApp opens the configured (or hermetic) database as the integration storage and builds the integration
// exchange from the same configuration.
func initApp() *errs.Error {
	var args config.CmdArgs
	dataDir := config.GetDataDirSafe()
	if dir, text, ok := testutil.HermeticDBConfig(); ok {
		args = config.CmdArgs{NoDefault: true, DataDir: dir, ConfigData: text}
		dataDir = dir
	}
	snapshot, err := config.LoadRuntimeSnapshot(&args)
	if err != nil {
		return err
	}
	cfg := snapshot.View()
	args.SetLog(true)
	integrationCfg = cfg
	err = setupTestExchange()
	if err != nil {
		return err
	}
	ctx := context.Background()
	storage, err := OpenStorage(ctx, cfg.Database, dataDir)
	if err != nil {
		return err
	}
	if err = storage.EnsureSchema(ctx, cfg.Database); err != nil {
		storage.Close()
		return err
	}
	integrationStorage = storage
	integrationSymbols = NewCatalogWithStorage(storage, nil, "")
	// QuestDB writes of the instrument master need a recovery directory, as runtime.New binds one
	if err_ := BindExSymbolRecoveryDir(integrationSymbols, dataDir); err_ != nil {
		return errs.New(core.ErrBadConfig, err_)
	}
	return nil
}

func TestGetKrange(t *testing.T) {
	testutil.RequireIntegration(t)
	err := initApp()
	if err != nil {
		panic(err)
	}
	sess, conn, err := integrationConn(context.Background())
	if err != nil {
		panic(err)
	}
	defer conn.Release()
	start, stop := sess.GetKlineRange(12, "1m")
	log.Info("krange", zap.Int64("start", start), zap.Int64("stop", stop))
}

func TestBuildQuestKlineRewriteSQLKeepsDynamicColumnsAndWAL(t *testing.T) {
	columns := []qdbx.Column{
		{Name: "sid", Type: "INT", UpsertKey: true},
		{Name: "ts", Type: "TIMESTAMP", Designated: true, UpsertKey: true},
		{Name: "open", Type: "DOUBLE"},
		{Name: "signal", Type: "STRING"},
		{Name: "quality", Type: "LONG"},
	}
	got, err := buildQuestKlineRewriteSQLChecked("kline_1m_compact", "bar_crypto_1m", `"sid" IN (7)`, "week", columns)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`SELECT "sid", "ts", "open", "signal", "quality"`,
		`FROM "bar_crypto_1m"`,
		`WHERE "sid" IN (7)`,
		`TIMESTAMP("ts") PARTITION BY WEEK WAL`,
		`DEDUP UPSERT KEYS("sid", "ts")`,
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("rewrite SQL %q missing %q", got, want)
		}
	}
}

func TestBuildQuestKlineRewriteSQLRejectsSchemaWithoutDesignatedTimestamp(t *testing.T) {
	columns := []qdbx.Column{
		{Name: "sid", Type: "INT", UpsertKey: true},
		{Name: "metric", Type: "DOUBLE"},
	}
	if _, err := buildQuestKlineRewriteSQLChecked("tmp", "bar_crypto_1m", `"sid" = 7`, "WEEK", columns); err == nil {
		t.Fatal("expected missing designated timestamp to reject CTAS")
	}
}

func TestBuildQuestKlineAggregateQueryUsesDesignatedSnapshotColumn(t *testing.T) {
	columns := []qdbx.Column{
		{Name: "sid", Type: "INT", UpsertKey: true},
		{Name: "event_time", Type: "TIMESTAMP", Designated: true, UpsertKey: true},
		{Name: "open", Type: "DOUBLE"},
		{Name: "signal", Type: "STRING"},
	}
	query, fields, err := buildQuestKlineAggregateQuery("kline_custom", columns)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(query, `cast("event_time" as long)/1000`) ||
		!strings.Contains(query, `WHERE "sid" = $1 AND "event_time" >= $2`) ||
		strings.Contains(query, `"event_time", "open"`) {
		t.Fatalf("aggregate query did not use the schema timestamp correctly: %q", query)
	}
	if !reflect.DeepEqual(fields, []string{"open", "signal"}) {
		t.Fatalf("unexpected aggregate fields: %v", fields)
	}
}

func TestBuildQuestRewriteSQLUsesTableColumnSchemaProperties(t *testing.T) {
	columns := []qdbx.Column{
		{Name: "instrument", Type: "SYMBOL", UpsertKey: true},
		{Name: "event_time", Type: "TIMESTAMP", Designated: true, UpsertKey: true},
		{Name: "metric", Type: "DOUBLE"},
		{Name: "optional_note", Type: "STRING"},
	}

	got, err := qdbx.BuildRewriteSQL("series_compact", "series", "instrument = 'BTC'", "month", "event_time", columns)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`SELECT "instrument", "event_time", "metric", "optional_note"`,
		`FROM "series"`,
		`TIMESTAMP("event_time") PARTITION BY MONTH WAL`,
		`DEDUP UPSERT KEYS("instrument", "event_time")`,
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("rewrite SQL %q missing %q", got, want)
		}
	}
	if strings.Contains(got, `DEDUP UPSERT KEYS("sid", "ts")`) || strings.Contains(got, `TIMESTAMP("ts")`) {
		t.Fatalf("rewrite SQL hard-coded schema properties: %q", got)
	}
}

func TestInsertKLinesLockedDoesNotReacquireTableReadLock(t *testing.T) {
	storage := testStorage(t, true)

	const table = "bar_crypto_1m"
	releaseRead, rerr := storage.lockTableRead(context.Background(), table)
	if rerr != nil {
		t.Fatal(rerr)
	}
	released := false
	t.Cleanup(func() {
		if !released {
			releaseRead()
		}
	})

	writerStarted := make(chan struct{})
	writerAcquired := make(chan struct{})
	go func() {
		close(writerStarted)
		releaseWrite, err := storage.tableLocks().Exclusive(context.Background(), table)
		close(writerAcquired)
		if err == nil {
			_ = releaseWrite()
		}
	}()
	<-writerStarted
	time.Sleep(10 * time.Millisecond)

	execs := 0
	db := &visibilityDBStub{exec: func(_ string, _ ...interface{}) (pgconn.CommandTag, error) {
		execs++
		return pgconn.NewCommandTag("INSERT 0 1"), nil
	}}
	done := make(chan *errs.Error, 1)
	go func() {
		_, err := storage.NewQueries(db).WithKlineRuntimeOptions(testKlineOptions(storage)).insertKLinesLocked("1m", 7, []*banexg.Kline{{Time: 1_700_000_000_000}})
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("locked kline insert failed: %v", err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("locked kline insert blocked behind its own queued writer")
	}
	if execs != 1 {
		t.Fatalf("expected one insert statement, got %d", execs)
	}
	releaseRead()
	released = true
	select {
	case <-writerAcquired:
	case <-time.After(time.Second):
		t.Fatal("queued table writer did not acquire after read lock release")
	}
}

func TestInsertOHLCVRowsLockedDoesNotReacquireTableReadLock(t *testing.T) {
	storage := testStorage(t, true)

	const table = "bar_crypto_1m"
	releaseRead, rerr := storage.lockTableRead(context.Background(), table)
	if rerr != nil {
		t.Fatal(rerr)
	}
	released := false
	t.Cleanup(func() {
		if !released {
			releaseRead()
		}
	})

	writerStarted := make(chan struct{})
	writerAcquired := make(chan struct{})
	go func() {
		close(writerStarted)
		releaseWrite, err := storage.tableLocks().Exclusive(context.Background(), table)
		close(writerAcquired)
		if err == nil {
			_ = releaseWrite()
		}
	}()
	<-writerStarted
	time.Sleep(10 * time.Millisecond)

	execs := 0
	db := &visibilityDBStub{exec: func(_ string, _ ...interface{}) (pgconn.CommandTag, error) {
		execs++
		return pgconn.NewCommandTag("INSERT 0 1"), nil
	}}
	done := make(chan *errs.Error, 1)
	go func() {
		_, err := storage.NewQueries(db).WithKlineRuntimeOptions(testKlineOptions(storage)).insertOHLCVRowsLocked(BarFamilyByName(BarFamilyCrypto), "1m", []*DataSeries{{
			Sid: 7, TimeMS: 1_700_000_000_000,
			Values: map[string]any{"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 3.0},
		}})
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("locked OHLCV insert failed: %v", err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("locked OHLCV insert blocked behind its own queued writer")
	}
	if execs != 1 {
		t.Fatalf("expected one insert statement, got %d", execs)
	}
	releaseRead()
	released = true
	select {
	case <-writerAcquired:
	case <-time.After(time.Second):
		t.Fatal("queued table writer did not acquire after read lock release")
	}
}

type adjustmentUnavailableExchange struct {
	banexg.BanExchange
	info *banexg.ExgInfo
}

func (e *adjustmentUnavailableExchange) Info() *banexg.ExgInfo { return e.info }

type adjustmentProviderExchange struct {
	banexg.BanExchange
	info   *banexg.ExgInfo
	called bool
}

func (e *adjustmentProviderExchange) Info() *banexg.ExgInfo { return e.info }

func (e *adjustmentProviderExchange) CalcAdjFactors(*config.CmdArgs) *errs.Error {
	e.called = true
	return nil
}

func TestCalcAdjFactorsReturnsExplicitMissingCapabilityError(t *testing.T) {
	exchange := &adjustmentUnavailableExchange{
		info: &banexg.ExgInfo{ID: "adapter", MarketType: banexg.MarketSpot},
	}
	err := CalcAdjFactorsWithExchange(&config.CmdArgs{OutPath: t.TempDir()}, exchange)
	if err == nil || err.Code != errs.CodeNotSupport {
		t.Fatalf("CalcAdjFactors error = %v, want CodeNotImplement", err)
	}
	if strings.Contains(strings.ToLower(err.Message()), "china") {
		t.Fatalf("missing capability error leaked an exchange-specific fallback: %v", err.Message())
	}
}

func TestCalcAdjFactorsUsesAdapterCapability(t *testing.T) {
	exchange := &adjustmentProviderExchange{
		info: &banexg.ExgInfo{ID: "adapter", MarketType: banexg.MarketSpot},
	}
	if err := CalcAdjFactorsWithExchange(&config.CmdArgs{OutPath: t.TempDir()}, exchange); err != nil {
		t.Fatal(err)
	}
	if !exchange.called {
		t.Fatal("adapter adjustment-factor capability was not called")
	}
}

func TestCalcAdjFactorsAcceptsExplicitCalculator(t *testing.T) {
	args := &config.CmdArgs{OutPath: t.TempDir()}
	called := false
	err := CalcAdjFactorsWithExchange(args, nil, AdjFactorCalculator(func(got *config.CmdArgs) *errs.Error {
		called = got == args
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	if !called {
		t.Fatal("explicit adjustment-factor calculator was not called")
	}
}

func TestCalcAdjFactorsPreservesArgumentValidation(t *testing.T) {
	if err := CalcAdjFactorsWithExchange(nil, nil); err == nil || err.Code != errs.CodeParamRequired {
		t.Fatalf("nil args error = %v, want CodeParamRequired", err)
	}
	if err := CalcAdjFactorsWithExchange(&config.CmdArgs{}, nil); err == nil || err.Code != errs.CodeParamRequired {
		t.Fatalf("missing output error = %v, want CodeParamRequired", err)
	}
	if err := CalcAdjFactorsWithExchange(&config.CmdArgs{OutPath: t.TempDir()}, nil,
		AdjFactorCalculator(func(*config.CmdArgs) *errs.Error { return nil }),
		AdjFactorCalculator(func(*config.CmdArgs) *errs.Error { return nil })); err == nil || err.Code != errs.CodeParamInvalid {
		t.Fatalf("duplicate calculator error = %v, want CodeParamInvalid", err)
	}
}
