package live

import (
	"context"
	"io"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/gofiber/fiber/v2"
)

// historyFixture is a dry-run bot whose accounts share one task of one order database.
type historyFixture struct {
	deps *biz.RuntimeDeps
	app  *fiber.App
}

func newHistoryFixture(t *testing.T, accounts ...string) *historyFixture {
	t.Helper()
	deps := testHandlerDeps(t)
	cfgs := map[string]*config.AccountConfig{}
	for _, name := range accounts {
		cfgs[name] = &config.AccountConfig{}
		deps.Orders.SetTask(name, &ormo.BotTask{ID: 1})
	}
	deps.DefaultAccount = accounts[0]
	deps.Config = config.NewSpec(&config.Config{Accounts: cfgs, BaseCurrency: "USDT", WalletAmounts: map[string]float64{"USDT": 1000}})
	deps.Accounts = rtenv.NewAccountBook(cfgs)
	deps.Orders.BindTradesPath(filepath.Join(t.TempDir(), "orders.db"))
	if _, conn, err := deps.Orders.Conn(context.Background(), true); err != nil {
		t.Fatal(err)
	} else {
		conn.Close()
	}
	biz.InitFakeWallets(deps)
	app := fiber.New()
	RegisterBotAPI(app, deps)
	return &historyFixture{deps: deps, app: app}
}

// archive stores one closed position of account under the key an execution-backed runtime writes.
func (f *historyFixture) archive(t *testing.T, account, lot string, profit float64, exitMS int64) int64 {
	t.Helper()
	od := &ormo.InOutOrder{
		IOrder: &ormo.IOrder{TaskID: 1, Symbol: "A/USDT", Sid: 1, Timeframe: "1m", Strategy: "s", Status: ormo.InOutStatusFullExit,
			Profit: profit, ProfitRate: profit / 100, EnterAt: exitMS - 60_000, ExitAt: exitMS, QuoteCost: 100},
		Enter: &ormo.ExOrder{TaskID: 1, Symbol: "A/USDT", Enter: true, Side: "buy", Average: 50, Amount: 2, Filled: 2, Status: ormo.OdStatusClosed},
		Exit:  &ormo.ExOrder{TaskID: 1, Symbol: "A/USDT", Side: "sell", Average: 51, Amount: 2, Filled: 2, Status: ormo.OdStatusClosed, UpdateAt: exitMS},
		Info:  map[string]any{"shared_lot": lot},
	}
	id, err := f.deps.Orders.ArchiveOrder(context.Background(), od, "venue|"+account+"|USDT|s|"+lot)
	if err != nil || id == 0 {
		t.Fatalf("archive %s/%s: %d %v", account, lot, id, err)
	}
	return id
}

// doReqAs is doReq for a selected account.
func doReqAs(t *testing.T, app *fiber.App, method, url, account string) (int, string) {
	t.Helper()
	req := httptest.NewRequest(method, url, nil)
	req.Header.Set("X-Account", account)
	resp, err := app.Test(req, 120000)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(data)
}
