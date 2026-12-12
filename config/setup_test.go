package config

import (
	"os"
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/rule"
)

func TestMain(m *testing.M) {
	btime.Setup()
	calendar.RegisterTimeframes()
	RegisterRuleCatalog(rule.NewCatalog())
	os.Exit(m.Run())
}
