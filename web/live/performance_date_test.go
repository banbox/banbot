package live

import (
	"testing"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/runtime"
)

func TestPerformanceDateUsesRuntimeLocation(t *testing.T) {
	previous := btime.LocShow
	btime.LocShow = time.FixedZone("legacy", -8*60*60)
	t.Cleanup(func() { btime.LocShow = previous })
	snapshot, err := config.LoadRuntimeSnapshot(&config.CmdArgs{
		DataDir: t.TempDir(), NoDefault: true, TimeZone: "Asia/Shanghai",
		ConfigData: `
exchange:
  name: binance
market_type: linear
time_start: "2024-01-01"
time_end: "2024-01-02"
stake_currency: [USDT]
`,
	})
	if err != nil {
		t.Fatal(err)
	}
	process := runtime.NewProcess()
	t.Cleanup(process.Close)
	rt, createErr := process.NewRuntime(runtime.Options{Config: snapshot.View(), DisplayLocation: snapshot.Location()})
	if createErr != nil {
		t.Fatal(createErr)
	}
	deps := rt.BizDeps()
	handlers := newAPIHandlers(&deps)
	location, locationErr := handlers.performanceLocation("")
	if locationErr != nil {
		t.Fatal(locationErr)
	}
	timestamp := time.Date(2026, 9, 30, 23, 0, 0, 0, time.UTC).UnixMilli()
	for period, expected := range map[string]string{"month": "2026-10", "day": "2026-10-01", "week": "2026-09-28"} {
		if got := performanceDate(timestamp, period, location); got != expected {
			t.Fatalf("period %q = %q, want %q", period, got, expected)
		}
	}
	location, locationErr = handlers.performanceLocation("America/New_York")
	if locationErr != nil {
		t.Fatal(locationErr)
	}
	if got := performanceDate(timestamp, "month", location); got != "2026-09" {
		t.Fatalf("browser override month = %q", got)
	}
}
