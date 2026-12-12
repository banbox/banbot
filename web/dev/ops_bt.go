package dev

import (
	"slices"

	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

// btOps are the backtest, optimisation and task center operations (REST routes and MCP tools).
func (s *DevServer) btOps() []op.Op {
	return slices.Concat(s.taskOps())
}

// jsonOnlyOp names the cancellation routes that refuse non-JSON bodies.
func jsonOnlyOp(name string) bool {
	return name == "cancel_task" || name == "cancel_backtest" || name == "cancel_optimize"
}

// regBtOps mounts the backtest operations under the dev API group.
func (s *DevServer) regBtOps(api fiber.Router) {
	var plain, jsonOnly []op.Op
	for _, o := range s.btOps() {
		if jsonOnlyOp(o.Meta().Name) {
			jsonOnly = append(jsonOnly, o)
		} else {
			plain = append(plain, o)
		}
	}
	op.Fiber(api, op.FiberOptions{}, plain...)
	op.Fiber(api, op.FiberOptions{Before: []fiber.Handler{devSameOrigin, devCancellationRequest}}, jsonOnly...)
}
