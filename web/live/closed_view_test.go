package live

import (
	"context"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
)

// The live order table keeps a closed lot's view until retention: the dashboard must not count it as open.
func TestDashboardIgnoresClosedViewsInOpenTable(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.Orders.BindTradesPath(filepath.Join(t.TempDir(), "orders.db"))
	if _, conn, err := deps.Orders.Conn(context.Background(), true); err != nil {
		t.Fatal(err)
	} else {
		conn.Close()
	}
	deps.Symbols = catalog.NewCatalogForVenue("closed-view")
	eth := &orm.Instrument{ID: 7, Scope: deps.Symbols.Venue(), Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"}
	deps.Symbols.Cache(eth)
	h := newAPIHandlers(deps)
	open, lock := h.OpenOrders("acc")
	lock.Lock()
	for id, status := range map[int64]int64{1: ormo.InOutStatusFullEnter, 2: ormo.InOutStatusFullExit} {
		open[id] = &ormo.InOutOrder{
			IOrder: &ormo.IOrder{ID: id, Sid: 7, Symbol: "ETH/USDT", Status: status},
			Enter:  &ormo.ExOrder{Average: 25, Filled: 4},
		}
	}
	lock.Unlock()
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	RegisterBotAPI(app, deps)

	if code, body := doReq(t, app, http.MethodGet, "/today_num", ""); code != http.StatusOK || !strings.Contains(body, `"dayOpenNum":1,`) {
		t.Errorf("/today_num = %d %s", code, body)
	}
}
