package data

import (
	"context"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/banbox/banbot/web/workspace/httpguard"
	"os"
	"slices"
	"sync"
	"testing"

	wdeploy "github.com/banbox/banbot/web/workspace/deploy"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/internal/testenv"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/web/dev/backtest"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

func TestMain(m *testing.M) {
	testenv.Setup()
	os.Exit(m.Run())
}

func newTestDevServer(dataDir string) *Handlers {
	return newServer(&data.RuntimeDeps{Env: &rtenv.Env{Config: config.NewSpecWithDirs(nil, dataDir, "")}})
}

// peerSet holds the domains of the test server that are not part of this package.
type peerSet struct {
	bt *backtest.Handlers
}

var testPeers sync.Map // *Handlers -> *peerSet

func peersOf(s *Handlers) *peerSet { p, _ := testPeers.Load(s); return p.(*peerSet) }

// newServer composes the domains the way newDevServer in the dev package does.
func newServer(deps *data.RuntimeDeps) *Handlers { return newDevServer(testDeps{Data: deps}) }

// testDeps are the construction inputs of a test server.
type testDeps struct {
	Data             *data.RuntimeDeps
	SetupOnly        bool
	SetupArgs        *config.LoadOptions
	DeploymentConfig *config.Spec
	InspectPaper     func(context.Context, *config.Spec, []string) []wdeploy.Check
}

func newDevServer(deps testDeps) *Handlers {
	core := common.NewCore(deps.Data, nil, deps.SetupOnly, deps.SetupArgs, nil)
	bt := backtest.New(core, nil, nil)
	s := New(core, nil)
	testPeers.Store(s, &peerSet{bt: bt})
	return s
}

// regAPI mounts the routes the way DevServer.RegAPI does.
func regAPI(s *Handlers, api fiber.Router) {
	op.Fiber(api, op.FiberOptions{Principal: base.OwnerPrincipal}, slices.Concat(s.SymbolOps(), s.DataOps())...)
	devapi.MountOps(api, []op.Op{s.DownloadTaskOp()})
	op.Fiber(api, op.FiberOptions{Principal: base.OwnerPrincipal, Before: []fiber.Handler{httpguard.Guard(), httpguard.LimitBody(SeriesDownloadBodyLimit)}}, s.DiagnosticOps()...)
	httpguard.MountStrict(api, s.AuditOps(), httpguard.Guard())
}

// mcpRegistry registers the tools the way DevServer.MCPRegistry does.
func mcpRegistry(s *Handlers) *mcp.Registry {
	r := mcp.NewRegistry("test", "UTC")
	s.RegisterMCPData(r)
	peersOf(s).bt.RegisterMCPBacktest(r)
	return r
}
