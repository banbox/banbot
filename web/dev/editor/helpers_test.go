package editor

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
	"github.com/banbox/banbot/web/dev/backtest"
	"github.com/banbox/banbot/web/dev/common"
	ddata "github.com/banbox/banbot/web/dev/data"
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
	data *ddata.Handlers
	bt   *backtest.Handlers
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
	s := New(core, d)
	testPeers.Store(s, &peerSet{data: d, bt: bt})
	return s
}

// regAPI mounts the routes the way DevServer.RegAPI does.
func regAPI(s *Handlers, api fiber.Router) {
	p := peersOf(s)
	op.Fiber(api, op.FiberOptions{Principal: testPrincipal}, slices.Concat(p.data.SymbolOps(), p.data.DataOps(), s.EditorOps(), s.ScriptOps())...)
}

// mcpRegistry registers the tools the way DevServer.MCPRegistry does.
func mcpRegistry(s *Handlers) *mcp.Registry {
	r := mcp.NewRegistry("test", "UTC")
	s.RegisterMCPStrategy(r)
	s.RegisterMCPScript(r)
	return r
}

// testPrincipal is the dashboard owner of the mounted test routes.
func testPrincipal(*fiber.Ctx) (op.Principal, error) { return op.Principal{Level: op.Edit}, nil }
