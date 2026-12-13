package deploy

import (
	"context"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/workspace/devapi"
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
	ddata "github.com/banbox/banbot/web/dev/data"
	"github.com/banbox/banbot/web/dev/editor"
	"github.com/banbox/banbot/web/dev/research"
	"github.com/banbox/banbot/web/dev/tasks"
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
	bt       *backtest.Handlers
	research *research.Handlers
	editor   *editor.Handlers
	data     *ddata.Handlers
	tasks    *tasks.Handlers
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
	InspectPaper     func(context.Context, *config.Spec, string) []wdeploy.Check
}

func newDevServer(deps testDeps) *Handlers {
	core := common.NewCore(deps.Data, nil, deps.SetupOnly, deps.SetupArgs, nil)
	d := ddata.New(core, nil)
	bt := backtest.New(core, nil, nil)
	ed := editor.New(core, d)
	res := research.New(core, bt)
	s := New(core, bt, res, ed, deps.DeploymentConfig, deps.InspectPaper)
	testPeers.Store(s, &peerSet{bt: bt, research: res, editor: ed, data: d, tasks: tasks.New(core, d, ed)})
	return s
}

// regAPI mounts the routes the way DevServer.RegAPI does.
func regAPI(s *Handlers, api fiber.Router) {
	p := peersOf(s)
	s.RegSetupAPI(api)
	s.RegConnectAPI(api)
	op.Fiber(api, op.FiberOptions{Principal: base.OwnerPrincipal}, slices.Concat(p.data.SymbolOps(), p.data.DataOps(), p.editor.EditorOps())...)
	p.research.RegFactorResearchAPI(api)
	devapi.MountOps(api, slices.Concat(p.tasks.TaskOps(), p.bt.BtReportOps(), p.bt.BtExtOps(p.data.DownloadTaskOp()), p.bt.ReportFileOps(), p.research.OptimizeOps()))
	p.research.RegOptimizeAPI(api)
	op.Fiber(api, op.FiberOptions{Principal: base.OwnerPrincipal}, p.editor.ScriptOps()...)
	p.tasks.RegTaskCenterAPI(api)
	s.RegDeployAPI(api)
	s.RegPackageAPI(api)
}

// mcpRegistry registers the tools the way DevServer.MCPRegistry does.
func mcpRegistry(s *Handlers) *mcp.Registry {
	r := mcp.NewRegistry("test", "UTC")
	s.RegisterMCPSetup(r)
	s.RegisterMCPDeployments(r)
	return r
}
