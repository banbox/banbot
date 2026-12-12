package dev

import (
	"github.com/banbox/banbot/web/op"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gofiber/fiber/v2"
)

// Declared maxima answer 400 before any storage is touched.
func TestDevListEndpointsRejectExcessiveLimit(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(s.Stop)
	app := newWebApp()
	op.Fiber(app, op.FiberOptions{}, s.symbolOps()...)
	app.Get("/tasks", s.getBtTasks)
	app.Get("/symbols", s.getSymbolsHandler)
	app.Get("/logs", s.getLogs)
	for _, tc := range []struct{ path string }{
		{"/symbol_data?id=1&tf=1m&limit=5001"},
		{"/symbol_data?id=1&tf=1m&limit=-1"},
		{"/symbol_gaps?id=1&limit=1001"},
		{"/tasks?limit=501"},
		{"/symbols?limit=5001"},
		{"/logs?limit=1048577"},
	} {
		req := httptest.NewRequest(http.MethodGet, tc.path, nil)
		rsp, err := app.Test(req)
		if err != nil {
			t.Fatal(err)
		}
		rsp.Body.Close()
		if rsp.StatusCode != fiber.StatusBadRequest {
			t.Errorf("%s = %d, want 400", tc.path, rsp.StatusCode)
		}
	}
}
