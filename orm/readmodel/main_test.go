package readmodel_test

import (
	"os"
	"testing"

	"github.com/banbox/banbot/internal/testenv"
	"github.com/banbox/banbot/orm/schemas"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestMain(m *testing.M) {
	testenv.Setup()
	storagetest.KitRefSteps = schemas.RefSteps() // the real-database fixtures create every reference table
	unlock := testenv.LockRealDB()
	code := m.Run()
	unlock()
	os.Exit(code)
}
