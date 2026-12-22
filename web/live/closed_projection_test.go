package live

import (
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/gofiber/fiber/v2"
)

// Execution-backed runtimes keep closed orders in the in-memory open map until they are retired; the dashboard
// counts and the open profit must ignore them.
func TestTodayNumIgnoresClosedProjections(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	deps.Config = config.NewSpec(&config.Config{Accounts: deps.AccountConfigs(), BaseCurrency: "USDT",
		WalletAmounts: map[string]float64{"USDT": 1000}})
	biz.InitFakeWallets(deps)
	app := fiber.New()
	RegisterBotAPI(app, deps)

	open, lock := deps.Orders.GetOpenODs("acc")
	lock.Lock()
	open[1] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1, Symbol: "A/USDT", Status: ormo.InOutStatusFullEnter, Profit: 2}}
	open[2] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 2, Symbol: "A/USDT", Status: ormo.InOutStatusFullExit, Profit: -7}}
	lock.Unlock()

	var got struct {
		DayOpenNum int     `json:"dayOpenNum"`
		DayOpenPft float64 `json:"dayOpenPft"`
	}
	getJSON(t, app, "/today_num", &got)
	if got.DayOpenNum != 1 || got.DayOpenPft != 2 {
		t.Fatalf("today_num = %+v, want one open order with profit 2", got)
	}
}
