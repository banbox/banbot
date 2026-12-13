package live

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/banbox/banbot/biz/account"

	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
)

type partialCloseManager struct {
	account.IOrderMgr
	calls int
}

func (m *partialCloseManager) ExitOrder(order *ormo.InOutOrder, _ *strat.ExitReq) (*ormo.InOutOrder, *errs.Error) {
	m.calls++
	if order.ID == 2 {
		return nil, errs.NewMsg(errs.CodeRunTime, "submission was not confirmed")
	}
	return order, nil
}

func TestDashboardClosePartialFailureReturnsOriginalCounts(t *testing.T) {
	deps := testHandlerDeps(t)
	orders, lock := deps.Orders.GetOpenODs("acc")
	lock.Lock()
	for _, id := range []int64{1, 2} {
		orders[id] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: id, Status: ormo.InOutStatusFullEnter}}
	}
	lock.Unlock()
	manager := &partialCloseManager{}
	deps.Trading.SetOrderManager("acc", manager)
	h := newAPIHandlers(deps)
	app := fiber.New()
	app.Use(func(c *fiber.Ctx) error {
		c.Locals("accounts", map[string]string{"acc": "admin"})
		return c.Next()
	})
	h.MountDashboardOps(app.Group("/api/bot"))
	var firstError string
	for _, replay := range []bool{false, true} {
		req := httptest.NewRequest(http.MethodPost, "/api/bot/exit_order", strings.NewReader(`{"order_id":"all"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Account", "acc")
		req.Header.Set("Idempotency-Key", "same-request")
		res, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		var body struct {
			CloseNum   int    `json:"closeNum"`
			FailNum    int    `json:"failNum"`
			Idempotent bool   `json:"idempotent"`
			ErrMsg     string `json:"errMsg"`
		}
		err = json.NewDecoder(res.Body).Decode(&body)
		_ = res.Body.Close()
		if err != nil || res.StatusCode != http.StatusOK || body.CloseNum != 1 || body.FailNum != 1 || body.Idempotent != replay || body.ErrMsg == "" || manager.calls != 2 {
			t.Fatalf("HTTP %d result = %+v, error = %v, manager calls = %d", res.StatusCode, body, err, manager.calls)
		}
		if replay && body.ErrMsg != firstError {
			t.Fatalf("retry error = %q, want %q", body.ErrMsg, firstError)
		}
		firstError = body.ErrMsg
	}
}
