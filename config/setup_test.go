package config

import (
	"os"
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/calendar/ohlcv"
	"github.com/banbox/banbot/rule/profile"
)

func TestMain(m *testing.M) {
	btime.Setup()
	ohlcv.RegisterTimeframes()
	RegisterRuleCatalog(profile.NewCatalog())
	os.Exit(m.Run())
}
