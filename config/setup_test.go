package config

import (
	"os"
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/market/calendar/ohlcv"
)

func TestMain(m *testing.M) {
	btime.Setup()
	ohlcv.RegisterTimeframes()
	os.Exit(m.Run())
}
