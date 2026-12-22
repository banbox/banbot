package live

import (
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/gofiber/fiber/v2"
)

// A dry_run account has no API key: reading its position mode must not query the exchange (it used to answer
// 503 with an AccKeyError stack trace on every dashboard load).
func TestPositionModeDryRunDoesNotQueryExchange(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	deps.Config = config.NewSpec(&config.Config{Env: core.RunEnvDryRun, Accounts: deps.AccountConfigs(), BaseCurrency: "USDT",
		WalletAmounts: map[string]float64{"USDT": 1000}})
	biz.InitFakeWallets(deps)
	app := fiber.New()
	RegisterBotAPI(app, deps)

	var got struct {
		Reported  string `json:"reported"`
		Effective string `json:"effective"`
	}
	getJSON(t, app, "/position_mode", &got)
	if got.Reported != "oneway" || got.Effective != "oneway" {
		t.Fatalf("position_mode = %+v", got)
	}
}
