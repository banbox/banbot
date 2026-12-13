package catalogtest

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
)

// NewMemCatalog builds a catalog bound to an in-memory instrument master of the given backend (the package
// backend switch follows it for the duration of the test) with its own storage identity and recovery directory.
func NewMemCatalog(t *testing.T, quest bool, venue string) (*catalog.Catalog, *ormtest.MemInstrumentDB) {
	t.Helper()
	db := ormtest.NewMemInstrumentDB(quest)
	return NewMemCatalogOn(t, db, venue), db
}

// NewMemCatalogOn is another catalog (another runtime) on the same in-memory master.
func NewMemCatalogOn(t *testing.T, db *ormtest.MemInstrumentDB, venue string) *catalog.Catalog {
	t.Helper()
	identity := fmt.Sprintf("test:%s:%p:%d", t.Name(), db, time.Now().UnixNano())
	storage := ormStorage.NewStorage(nil, db.Quest, identity)
	storage.TestDB = db
	for _, tweak := range db.VisTweaks {
		tweak(storage.Visibility())
	}
	allocator := catalog.NewSIDAllocatorForStorage(identity, "")
	t.Cleanup(func() {
		_ = os.RemoveAll(allocator.SharedReservationRoot())
		_ = os.RemoveAll(storage.ProcessLockRoot())
	})
	state := catalog.NewCatalogWithStorage(storage, allocator, venue)
	if err := catalog.BindExSymbolRecoveryDir(state, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	return state
}
