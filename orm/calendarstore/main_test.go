package calendarstore

import (
	"os"
	"testing"

	"github.com/banbox/banbot/internal/testenv"
)

func TestMain(m *testing.M) {
	testenv.Setup()
	os.Exit(m.Run())
}
