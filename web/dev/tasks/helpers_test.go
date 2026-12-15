package tasks

import (
	"context"
	"github.com/banbox/banbot/web/workspace/devapi"
	tasks "github.com/banbox/banbot/web/workspace/task"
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
	data     *ddata.Handlers
	editor   *editor.Handlers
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
	d := ddata.New(core, nil)
	ed := editor.New(core, d)
	s := New(core, d, ed)
	testPeers.Store(s, &peerSet{bt: bt, research: research.New(core, bt), data: d, editor: ed})
	return s
}

// regAPI mounts the routes the way DevServer.RegAPI does.
func regAPI(s *Handlers, api fiber.Router) {
	p := peersOf(s)
	s.RegTaskCenterAPI(api)
	devapi.MountOps(api, slices.Concat(s.TaskOps(), p.bt.BtReportOps(), p.bt.BtExtOps(p.data.DownloadTaskOp()), p.bt.ReportFileOps(), p.research.OptimizeOps()))
	p.research.RegOptimizeAPI(api)
}

// mcpRegistry registers the tools the way DevServer.MCPRegistry does.
func mcpRegistry(s *Handlers) *mcp.Registry {
	r := mcp.NewRegistry("test", "UTC")
	p := peersOf(s)
	p.bt.RegisterMCPBacktest(r)
	s.RegisterMCPTaskCenter(r)
	op.MCP(r, slices.Concat(s.TaskOps(), p.bt.BtReportOps(), p.bt.BtExtOps(p.data.DownloadTaskOp()), p.research.OptimizeOps())...)
	return r
}

type (
	taskCenterRow = tasks.Row
	taskStatusOut = tasks.StatusOut
)
