package common

import (
	"sync"

	"github.com/banbox/banbot/biz/control"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/web/approval"
	"github.com/banbox/banbot/web/connect"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/scriptmcp"
	"github.com/banbox/banbot/web/wshub"
)

type Core struct {
	Deps           *biz.RuntimeDeps
	GatewayRead    bool
	Remote         *control.RemoteCommandService
	StrategyStatus strategyStatusTracker
	Lifecycle      DashboardLifecycle
	Approvals      *approval.Service
	Events         *wshub.Hub[string]
	journal        mcp.Idempotency // MCP write idempotency journal of this handler set
	LazyMu         sync.Mutex      // guards scriptEnvCache and connectSvc
	// scriptEnvCache and connectSvc are built on first use.
	ScriptEnvCache *scriptmcp.Env
	ConnectSvc     *connect.Service
}
