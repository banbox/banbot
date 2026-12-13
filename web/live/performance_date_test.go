package live

import (
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/runtime"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/gofiber/fiber/v2"
)

func TestPerformanceDateUsesRuntimeLocation(t *testing.T) {
	previous := btime.LocShow
	btime.LocShow = time.FixedZone("legacy", -8*60*60)
	t.Cleanup(func() { btime.LocShow = previous })
	snapshot, err := config.LoadRuntimeSnapshot(&config.CmdArgs{
		DataDir: t.TempDir(), NoDefault: true, TimeZone: "Asia/Shanghai",
		ConfigData: `
markets:
  crypto: {venue: binance, type: linear}
time_start: "2024-01-01"
time_end: "2024-01-02"
base_currency: USDT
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
	handlers := newAPIHandlers(deps)
	location, locationErr := handlers.DisplayLocation("")
	if locationErr != nil {
		t.Fatal(locationErr)
	}
	timestamp := time.Date(2026, 9, 30, 23, 0, 0, 0, time.UTC).UnixMilli()
	for period, expected := range map[string]string{"month": "2026-10", "day": "2026-10-01", "week": "2026-09-28"} {
		if got := portfolio.PerformanceDate(timestamp, period, location); got != expected {
			t.Fatalf("period %q = %q, want %q", period, got, expected)
		}
	}
	location, locationErr = handlers.DisplayLocation("America/New_York")
	if locationErr != nil {
		t.Fatal(locationErr)
	}
	if got := portfolio.PerformanceDate(timestamp, "month", location); got != "2026-09" {
		t.Fatalf("browser override month = %q", got)
	}
}

func TestDashboardTimeInputsRejectAmbiguousLocalTime(t *testing.T) {
	h := newAPIHandlers(testHandlerDeps(t))
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	h.MountDashboardOps(app.Group("", func(c *fiber.Ctx) error {
		c.Locals("accounts", map[string]string{"acc": "admin"})
		c.Request().Header.Set("X-Account", "acc")
		return c.Next()
	}))
	query := url.Values{"timezone": {"America/New_York"}, "start_time": {"2026-11-01 01:30"}}
	code, body := doReq(t, app, http.MethodGet, "/group_sta?"+query.Encode(), "")
	if code != http.StatusBadRequest || !strings.Contains(body, "is ambiguous in America/New_York") {
		t.Fatalf("group stats = %d %s", code, body)
	}
	code, body = doReq(t, app, http.MethodPost, "/start_trade_download",
		`{"timezone":"America/New_York","start_time":"2026-10-31T23:00:00-04:00","end_time":"2026-11-01 01:30","source":"trade"}`)
	if code != http.StatusBadRequest || !strings.Contains(body, "is ambiguous in America/New_York") {
		t.Fatalf("trade download = %d %s", code, body)
	}
}
