package catalogtest

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5/pgxpool"
)

// integrationSymbols is the symbol catalog shared by this package's gated integration tests; useIntegrationStorage
// rebinds it to the storage a test opened.
var IntegrationSymbols = catalog.NewCatalog()

// useIntegrationStorage makes storage the database of the integration helpers for the rest of the test.
func useIntegrationStorage(t testing.TB, storage *ormStorage.Storage, cfg *config.Config, dataDir string) {
	t.Helper()
	prevStorage, prevCfg, prevSymbols := storagetest.IntegrationStorage, storagetest.IntegrationCfg, IntegrationSymbols
	storagetest.IntegrationStorage, storagetest.IntegrationCfg = storage, cfg
	IntegrationSymbols = catalog.NewCatalogWithStorage(storage, nil, "")
	t.Cleanup(func() {
		storagetest.IntegrationStorage, storagetest.IntegrationCfg, IntegrationSymbols = prevStorage, prevCfg, prevSymbols
	})
	if dataDir != "" {
		if err := catalog.BindExSymbolRecoveryDir(IntegrationSymbols, dataDir); err != nil {
			t.Fatalf("bind exsymbol recovery dir: %v", err)
		}
	}
}

// openIntegrationPg opens the TimescaleDB the integration switch names (skips without one) as the integration
// storage.
func OpenIntegrationPg(t *testing.T) *ormStorage.Storage {
	t.Helper()
	storage, dataDir := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescale")
	useIntegrationStorage(t, storage, &config.Config{}, dataDir)
	return storage
}

// openIntegrationQdb opens the QuestDB the integration switch names (skips without one) as the integration storage.
func openIntegrationQdb(t *testing.T) *ormStorage.Storage {
	t.Helper()
	storage, dataDir := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	useIntegrationStorage(t, storage, &config.Config{}, dataDir)
	return storage
}

// integrationConn acquires a connection of the integration storage with the runtime options of the integration
// configuration, the integration catalog and exchange bound.
func IntegrationConn(ctx context.Context) (*ormStorage.Queries, *pgxpool.Conn, *errs.Error) {
	q, conn, err := storagetest.IntegrationStorage.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	options := ormStorage.NewKlineRuntimeOptions(&core.State{}, storagetest.IntegrationConfig(), time.Now().UnixMilli(), storagetest.IntegrationStorage)
	q = catalog.On(q.WithKlineRuntimeOptions(options)).WithSeriesCatalog(IntegrationSymbols)
	if ormtest.TestExchange != nil {
		q = q.WithExchange(ormtest.TestExchange)
	}
	return q, conn, nil
}

// integrationMarketLoad is the MarketLoad of the integration configuration.
func IntegrationMarketLoad() catalog.MarketLoad {
	return catalog.MarketLoad{Config: storagetest.IntegrationConfig(), DataDir: config.ResolveDataDir(""), Core: &core.State{}}
}

// loadIntegrationSymbols reads every stored exchange's symbols into
// integrationSymbols.
func LoadIntegrationSymbols() *errs.Error {
	ctx := context.Background()
	sess, conn, err := IntegrationConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	exchanges, err_ := catalog.On(sess).ListScopes(ctx)
	if err_ != nil {
		return ormStorage.NewDbErr(core.ErrDbReadFail, err_)
	}
	for _, exgID := range exchanges {
		if err = catalog.On(sess).WithCatalog(IntegrationSymbols).LoadVenue(ctx, exgID); err != nil {
			return err
		}
	}
	return nil
}

// initApp opens the configured (or hermetic) database as the integration storage and builds the integration
// exchange from the same configuration.
func InitApp() *errs.Error {
	var args config.LoadOptions
	dataDir := config.ResolveDataDir("")
	if dir, text, ok := testutil.HermeticDBConfig(); ok {
		args = config.LoadOptions{NoDefault: true, DataDir: dir, ConfigData: text}
		dataDir = dir
	}
	snapshot, err := config.LoadRuntimeSpec(&args)
	if err != nil {
		return err
	}
	cfg := snapshot.View()
	config.LogOptions{}.Install(true)
	storagetest.IntegrationCfg = cfg
	err = storagetest.SetupTestExchange()
	if err != nil {
		return err
	}
	ctx := context.Background()
	storage, err := ormStorage.OpenStorage(ctx, cfg.Database, dataDir)
	if err != nil {
		return err
	}
	if err = storage.EnsureSchema(ctx, cfg.Database, storagetest.KitRefSteps); err != nil {
		storage.Close()
		return err
	}
	storagetest.IntegrationStorage = storage
	IntegrationSymbols = catalog.NewCatalogWithStorage(storage, nil, "")
	// QuestDB writes of the instrument master need a recovery directory, as runtime.New binds one
	if err_ := catalog.BindExSymbolRecoveryDir(IntegrationSymbols, dataDir); err_ != nil {
		return errs.New(core.ErrBadConfig, err_)
	}
	return nil
}
