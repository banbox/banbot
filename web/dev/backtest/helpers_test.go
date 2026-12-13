package backtest

import (
	"context"
	"os"
	"slices"
	"sync"
	"testing"

	wdeploy "github.com/banbox/banbot/web/workspace/deploy"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/internal/testenv"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/web/dev/common"
	ddata "github.com/banbox/banbot/web/dev/data"
	"github.com/banbox/banbot/web/dev/editor"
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
	return newServer(&data.RuntimeDeps{Env: &rtenv.Env{Config: config.NewSnapshotWithDirs(nil, dataDir, "")}})
}

// peerSet holds the domains of the test server that are not part of this package.
type peerSet struct {
	data  *ddata.Handlers
	tasks *tasks.Handlers
}

var testPeers sync.Map // *Handlers -> *peerSet

func peersOf(s *Handlers) *peerSet { p, _ := testPeers.Load(s); return p.(*peerSet) }

// newServer composes the domains the way newDevServer in the dev package does.
func newServer(deps *data.RuntimeDeps) *Handlers { return newDevServer(testDeps{Data: deps}) }

// testDeps are the construction inputs of a test server.
type testDeps struct {
	Data             *data.RuntimeDeps
	SetupOnly        bool
	SetupArgs        *config.CmdArgs
	DeploymentConfig *config.RunSpec
	InspectPaper     func(context.Context, *config.RunSpec, string) []wdeploy.Check
}

func newDevServer(deps testDeps) *Handlers {
	core := common.NewCore(deps.Data, nil, deps.SetupOnly, deps.SetupArgs, nil)
	s := New(core, nil, nil)
	d := ddata.New(core, nil)
	testPeers.Store(s, &peerSet{data: d, tasks: tasks.New(core, d, editor.New(core, d))})
	return s
}

// regAPI mounts the routes the way DevServer.RegAPI does.
func regAPI(s *Handlers, api fiber.Router) {
	p := peersOf(s)
	p.tasks.RegTaskCenterAPI(api)
	api.Get("/bt_html", s.GetBtHtml)
	api.Get("/download", s.HandleDownload)
	api.Get("/compare_assets", s.GetCompareAssets)
	common.MountOps(api, slices.Concat(p.tasks.TaskOps(), s.BtReportOps(), s.BtExtOps(p.data.DownloadTaskOp())))
}

// mcpRegistry registers the tools the way DevServer.MCPRegistry does.
func mcpRegistry(s *Handlers) *mcp.Registry {
	r := mcp.NewRegistry("test", "UTC")
	p := peersOf(s)
	s.RegisterMCPBacktest(r)
	op.MCP(r, slices.Concat(p.tasks.TaskOps(), s.BtReportOps(), s.BtExtOps(p.data.DownloadTaskOp()))...)
	s.RegisterArtifactTools(r)
	return r
}
