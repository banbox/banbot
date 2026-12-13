package calendarstore

import (
	"os"
	"testing"

	"github.com/banbox/banbot/internal/testenv"
)

func TestMain(m *testing.M) {
	testenv.Setup()
	unlock := testenv.LockRealDB()
	code := m.Run()
	unlock()
	os.Exit(code)
}
