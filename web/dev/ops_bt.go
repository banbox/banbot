package dev

import (
	"slices"

	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

// btOps are the backtest, optimisation and task center operations (REST routes and MCP tools).
func (s *DevServer) btOps() []op.Op {
	return slices.Concat(s.taskOps(), s.btReportOps(), s.btExtOps(), s.optimizeOps(), []op.Op{
		bind(s, op.Meta{Name: "get_backtest_signals", Path: "/bt_signals", Level: op.Read, Idempotent: true,
			Summary: "Read a bounded page of backtest signals and fills. Continue with next_cursor even on an empty page",
			Paging:  &op.Paging{Max: 500, Default: 100}}, s.btSignalPage),
	})
}

// guardedOp names the routes that check the same-origin rule themselves, in addition to the server-wide rule.
func guardedOp(name string) bool {
	switch name {
	case "cancel_task", "cancel_backtest", "cancel_optimize", "rerun_backtest_ui", "bt_data_draft", "get_opt_trial_draft":
		return true
	}
	return false
}

// jsonOnlyOp names the cancellation routes that refuse non-JSON bodies.
func jsonOnlyOp(name string) bool {
	return name == "cancel_task" || name == "cancel_backtest" || name == "cancel_optimize"
}

// regBtOps mounts the backtest operations under the dev API group.
func (s *DevServer) regBtOps(api fiber.Router) {
	var plain, guarded, jsonOnly []op.Op
	for _, o := range s.btOps() {
		switch name := o.Meta().Name; {
		case jsonOnlyOp(name):
			jsonOnly = append(jsonOnly, o)
		case guardedOp(name):
			guarded = append(guarded, o)
		default:
			plain = append(plain, o)
		}
	}
	op.Fiber(api, op.FiberOptions{Principal: devPrincipal}, plain...)
	op.Fiber(api, op.FiberOptions{Principal: devPrincipal, Before: []fiber.Handler{devSameOrigin}}, guarded...)
	op.Fiber(api, op.FiberOptions{Principal: devPrincipal, Before: []fiber.Handler{devSameOrigin, devCancellationRequest}}, jsonOnly...)
}

// devPrincipal is the caller of a dev route: the dashboard owner, with the same-origin verdict of the request.
func devPrincipal(c *fiber.Ctx) (op.Principal, error) {
	return op.Principal{Level: op.Edit, IP: c.IP(), SameOrigin: sameOriginDevRequest(c)}, nil
}
