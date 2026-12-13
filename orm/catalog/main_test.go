package catalog

import (
	"os"
	"testing"

	"github.com/banbox/banbot/internal/testenv"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestMain(m *testing.M) {
	testenv.Setup()
	storagetest.KitRefSteps = []storage.RefSchemaStep{NameSchemaStep()}
	unlock := testenv.LockRealDB()
	code := m.Run()
	unlock()
	os.Exit(code)
}
