package refdata

import (
	"os"
	"testing"

	"github.com/banbox/banbot/internal/testenv"
	"github.com/banbox/banbot/orm/storage"
)

func TestMain(m *testing.M) {
	testenv.Setup()
	storage.KitRefSteps = []storage.RefSchemaStep{SchemaStep()}
	unlock := testenv.LockRealDB()
	code := m.Run()
	unlock()
	os.Exit(code)
}
