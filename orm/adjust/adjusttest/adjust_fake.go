package adjusttest

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
)

// adjTestEnv is one runtime (catalog + query handle) on a fake database.
type AdjTestEnv struct {
	Db      *AdjFakeDB
	Storage *ormStorage.Storage
	Catalog *catalog.Catalog
	Q       *ormStorage.Queries
}

// newAdjTestEnv builds a runtime on a new fake database. waitChecks is the poll budget of every QuestDB wait;
// opts tune its Storage (hooks, tolerances).
func NewAdjTestEnv(t *testing.T, quest bool, waitChecks int, opts ...ormStorage.StorageOption) *AdjTestEnv {
	t.Helper()
	opts = append([]ormStorage.StorageOption{storagetest.WithVisibilityPoll(ormtest.ScriptedPoll(waitChecks))}, opts...)
	return NewAdjTestEnvOn(t, NewAdjFakeDB(quest), opts...)
}

// NewAdjTestEnvOn is another runtime (its own catalog and cache) on the same database.
func NewAdjTestEnvOn(t *testing.T, db *AdjFakeDB, opts ...ormStorage.StorageOption) *AdjTestEnv {
	t.Helper()
	identity := fmt.Sprintf("test:%s:%p:%d", t.Name(), db, time.Now().UnixNano())
	if len(opts) == 0 {
		opts = []ormStorage.StorageOption{storagetest.WithVisibilityPoll(ormtest.ScriptedPoll(5))}
	}
	storage := ormStorage.NewStorage(nil, db.Quest, identity, opts...)
	storage.TestDB = db
	allocator := catalog.NewSIDAllocatorForStorage(identity, "")
	t.Cleanup(func() {
		_ = os.RemoveAll(allocator.SharedReservationRoot())
		_ = os.RemoveAll(storage.ProcessLockRoot())
	})
	env := &AdjTestEnv{Db: db, Storage: storage, Catalog: catalog.NewCatalogWithStorage(storage, allocator, "test")}
	env.Q = env.At(ormtest.AdjTestNow, false)
	return env
}

// at returns the runtime's query handle with the clock at nowMS, as a backtest or as a live process.
func (e *AdjTestEnv) At(nowMS int64, backtest bool) *ormStorage.Queries {
	return catalog.On(e.Storage.NewQueries(e.Db)).WithSeriesCatalog(e.Catalog).WithKlineRuntimeOptions(ormStorage.KlineRuntimeOptions{
		NowMS: nowMS, ClockValid: true, Backtest: backtest, Live: !backtest, Storage: e.Storage,
	})
}

func (e *AdjTestEnv) Instrument(t *testing.T, sid int32, symbol string) *orm.Instrument {
	t.Helper()
	ins := &orm.Instrument{ID: sid, Scope: "test", Asset: banexg.AssetStock, Kind: orm.KindSpot, Symbol: symbol, Base: symbol, Quote: "CNY"}
	if err := e.Catalog.CacheChecked(ins); err != nil {
		t.Fatal(err)
	}
	return e.Catalog.BySID(sid)
}
