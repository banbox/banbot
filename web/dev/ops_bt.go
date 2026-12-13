package dev

import (
	"github.com/banbox/banbot/web/workspace/devapi"
	"slices"

	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

// btOps are the backtest, optimisation and task center operations (REST routes and MCP tools).
func (s *DevServer) btOps() []op.Op {
	return slices.Concat(s.tasks.TaskOps(), s.backtest.BtReportOps(), s.backtest.BtExtOps(s.data.DownloadTaskOp()), s.research.OptimizeOps())
}

// regBtOps mounts the backtest operations under the dev API group.
func (s *DevServer) regBtOps(api fiber.Router) { devapi.MountOps(api, s.btOps()) }
