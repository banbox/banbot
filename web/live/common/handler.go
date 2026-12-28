package common

import (
	"sync"

	"github.com/banbox/banbot/biz/control"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/web/approval"
	"github.com/banbox/banbot/web/connect"
	"github.com/banbox/banbot/web/live/calllog"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/scriptmcp"
	"github.com/banbox/banbot/web/wshub"
)

type Core struct {
	Deps *biz.RuntimeDeps
	// Fleet is the process-level view of the API server this handler set belongs to (nil for a bare handler set).
	Fleet          *Fleet
	GatewayRead    bool
	Remote         *control.RemoteCommandService
	StrategyStatus strategyStatusTracker
	Lifecycle      DashboardLifecycle
	Approvals      *approval.Service
	// ApprovalsOff says why Approvals is nil, naming the configuration keys, for a caller that asks to write.
	ApprovalsOff string
	Events       *wshub.Hub[string]
	journal      mcp.Idempotency // MCP write idempotency journal of this handler set
	// MCPCalls records the tool calls of the live MCP endpoint; nil when the endpoint is off.
	MCPCalls *calllog.Log
	LazyMu   sync.Mutex // guards scriptEnvCache and connectSvc
	// scriptEnvCache and connectSvc are built on first use.
	ScriptEnvCache *scriptmcp.Env
	ConnectSvc     *connect.Service
}
