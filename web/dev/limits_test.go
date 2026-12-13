package dev

import (
	"github.com/banbox/banbot/web/base"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/banbox/banbot/web/op"

	"github.com/gofiber/fiber/v2"
)

// Declared maxima answer 400 before any storage is touched.
func TestDevListEndpointsRejectExcessiveLimit(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(func() { s.Stop() })
	app := newWebApp()
	op.Fiber(app, op.FiberOptions{Principal: base.OwnerPrincipal}, s.data.SymbolOps()...)
	op.Fiber(app, op.FiberOptions{Principal: base.OwnerPrincipal}, s.backtest.BtReportOps()...)
	for _, tc := range []struct{ path string }{
		{"/symbol_data?id=1&tf=1m&limit=5001"},
		{"/symbol_data?id=1&tf=1m&limit=-1"},
		{"/symbol_gaps?id=1&limit=1001"},
		{"/bt_tasks?limit=501"},
		{"/symbols?limit=5001"},
		{"/logs?limit=1048577"},
	} {
		req := httptest.NewRequest(http.MethodGet, tc.path, nil)
		rsp, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		rsp.Body.Close()
		if rsp.StatusCode != fiber.StatusBadRequest {
			t.Errorf("%s = %d, want 400", tc.path, rsp.StatusCode)
		}
	}
}
