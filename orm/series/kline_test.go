package series

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/jackc/pgx/v5/pgconn"
	"go.uber.org/zap"
)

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
	db := &ormtest.KlineSyncTestDB{}
	factoryCalled := false
	err := SyncKlineTFsWithDeps(&config.CmdArgs{Pairs: []string{"MISSING/USDT"}}, KlineSyncDeps{
		Context: context.Background(),
		Queries: storagetest.TestQueries(t, db, false),
		Symbols: []*orm.Instrument{{ID: 1, Scope: "first", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}},
		ExchangeFactory: func(context.Context, string, string) (banexg.BanExchange, *errs.Error) {
			factoryCalled = true
			return &ormtest.KlineSyncFactoryExchange{}, nil
		},
	}, nil)
	if err != nil {
		t.Fatalf("unknown pair sync error = %v", err)
	}
	if factoryCalled || db.Queries != 0 {
		t.Fatalf("unknown pair sync accessed factory=%t queries=%d", factoryCalled, db.Queries)
	}
}

func TestSyncKlineTFsWithDepsEnumeratesEveryStoredIdentity(t *testing.T) {
	db := &ormtest.KlineSyncTestDB{}
	var calls []string
	err := SyncKlineTFsWithDeps(&config.CmdArgs{Force: true}, KlineSyncDeps{
		Context: context.Background(),
		Queries: storagetest.TestQueries(t, db, false),
		Symbols: []*orm.Instrument{
			{ID: 1, Scope: "first", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
			{ID: 2, Scope: "second", Kind: orm.KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"},
			{ID: 3, Scope: "first", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"},
		},
		ExchangeFactory: func(_ context.Context, exchange, market string) (banexg.BanExchange, *errs.Error) {
			calls = append(calls, exchange+":"+market)
			return &ormtest.KlineSyncFactoryExchange{}, nil
		},
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "query rejected") {
		t.Fatalf("sync error = %v, want rejected query after factory enumeration", err)
	}
	if !reflect.DeepEqual(calls, []string{"first:spot", "second:linear"}) {
		t.Fatalf("factory identities = %v, want all stored exchange markets", calls)
	}
	if db.Queries != 1 {
		t.Fatalf("database queries = %d, want one FixKInfoZeros query", db.Queries)
	}
}

func TestGetKrange(t *testing.T) {
	testutil.RequireIntegration(t)
	err := catalogtest.InitApp()
	if err != nil {
		panic(err)
	}
	sess, conn, err := catalogtest.IntegrationConn(context.Background())
	if err != nil {
		panic(err)
	}
	defer conn.Release()
	start, stop := On(sess).GetKlineRange(context.Background(), 12, "1m")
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

func TestInsertKLinesLockedDoesNotReacquireTableReadLock(t *testing.T) {
	storage := storagetest.TestStorage(t, true)

	const table = "bar_crypto_1m"
	releaseRead, rerr := storage.LockTableRead(context.Background(), table)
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
		releaseWrite, err := storage.TableLocks().Exclusive(context.Background(), table)
		close(writerAcquired)
		if err == nil {
			_ = releaseWrite()
		}
	}()
	<-writerStarted
	time.Sleep(10 * time.Millisecond)

	execs := 0
	db := &ormtest.VisibilityDBStub{ExecX: func(_ string, _ ...interface{}) (pgconn.CommandTag, error) {
		execs++
		return pgconn.NewCommandTag("INSERT 0 1"), nil
	}}
	done := make(chan *errs.Error, 1)
	go func() {
		_, err := On(storage.NewQueries(db).WithKlineRuntimeOptions(storagetest.TestKlineOptions(storage))).insertKLinesLocked(context.Background(), "1m", 7, []*banexg.Kline{{Time: 1_700_000_000_000}})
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
	storage := storagetest.TestStorage(t, true)

	const table = "bar_crypto_1m"
	releaseRead, rerr := storage.LockTableRead(context.Background(), table)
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
		releaseWrite, err := storage.TableLocks().Exclusive(context.Background(), table)
		close(writerAcquired)
		if err == nil {
			_ = releaseWrite()
		}
	}()
	<-writerStarted
	time.Sleep(10 * time.Millisecond)

	execs := 0
	db := &ormtest.VisibilityDBStub{ExecX: func(_ string, _ ...interface{}) (pgconn.CommandTag, error) {
		execs++
		return pgconn.NewCommandTag("INSERT 0 1"), nil
	}}
	done := make(chan *errs.Error, 1)
	go func() {
		_, err := On(storage.NewQueries(db).WithKlineRuntimeOptions(storagetest.TestKlineOptions(storage))).insertOHLCVRowsLocked(context.Background(), orm.BarFamilyByName(orm.BarFamilyCrypto), "1m", []*orm.DataSeries{{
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

func TestCalcAdjFactorsReturnsExplicitMissingCapabilityError(t *testing.T) {
	exchange := &ormtest.AdjustmentUnavailableExchange{
		InfoX: &banexg.ExgInfo{ID: "adapter", MarketType: banexg.MarketSpot},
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
	exchange := &ormtest.AdjustmentProviderExchange{
		InfoX: &banexg.ExgInfo{ID: "adapter", MarketType: banexg.MarketSpot},
	}
	if err := CalcAdjFactorsWithExchange(&config.CmdArgs{OutPath: t.TempDir()}, exchange); err != nil {
		t.Fatal(err)
	}
	if !exchange.Called {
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
