package download

import (
	"os"
	"testing"

	"github.com/banbox/banbot/internal/testenv"
)

func TestMain(m *testing.M) {
	testenv.Setup()
	// the helper process of the pending-insert kill test runs while its parent holds the lock
	unlock := func() {}
	if os.Getenv("BANBOT_PENDINS_HELPER") != "1" {
		unlock = testenv.LockRealDB()
	}
	code := m.Run()
	unlock()
	os.Exit(code)
}
